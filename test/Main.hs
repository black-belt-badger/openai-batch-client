{-# LANGUAGE OverloadedStrings #-}
import Control.Monad (forM_)
import Data.Aeson (Value(String), eitherDecodeStrict', object, (.=))
import qualified Data.ByteString.Char8 as B8
import qualified Data.ByteString as BS
import Data.ByteString.Builder (byteString)
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.List (sort)
import Data.Text.Encoding (encodeUtf8)
import qualified Network.HTTP.Client as H
import Network.HTTP.Types
import qualified Network.Wai as W
import Network.Wai.Handler.Warp (testWithApplication)
import Network.Wai.Parse (FileInfo(..), lbsBackEnd, parseRequestBody)
import qualified OpenAI.Batch as B
import qualified OpenAI.Batch.JSONL as J
import OpenAI.Batch.Client
import qualified OpenAI.Responses as R
import System.Timeout (timeout)
import Test.Hspec
import JobsSpec (jobsSpec)
import RehearsalSpec (rehearsalSpec)

-- Exercise the public client on real HTTP sockets; only redirect the origin.
withPeer :: W.Application -> (Client -> IO a) -> IO a
withPeer = withPeerTimeout H.responseTimeoutDefault

withPeerTimeout :: H.ResponseTimeout -> W.Application -> (Client -> IO a) -> IO a
withPeerTimeout responseTimeout app action = testWithApplication (pure app) $ \port -> do
  manager <- loopbackManager responseTimeout port
  action (newClientWithManager manager "fixture-key")

loopbackManager :: H.ResponseTimeout -> Int -> IO H.Manager
loopbackManager responseTimeout port = do
  let redirect req
        | H.host req == "api.openai.com" && H.secure req =
            pure req {H.host = "127.0.0.1", H.secure = False, H.port = port}
        | H.host req == "127.0.0.1" && H.port req == port = pure req
        | otherwise = fail "unexpected origin"
  H.newManager (H.managerSetProxy H.noProxy H.defaultManagerSettings)
    { H.managerModifyRequest = redirect, H.managerResponseTimeout = responseTimeout }

fileReply :: W.Response
fileReply = W.responseLBS status200 [(hContentType,"application/json")]
  "{\"object\":\"file\",\"id\":\"file-from-upload\",\"purpose\":\"batch\",\"bytes\":101,\"created_at\":1,\"filename\":\"requests 1.jsonl\",\"status\":\"processed\"}"

jsonl :: BS.ByteString
jsonl = encodeUtf8 "{\"custom_id\":\"α\",\"method\":\"POST\",\"url\":\"/v1/responses\",\"body\":{\"model\":\"fixture\",\"input\":\"hello\"}}\r\n"

main :: IO ()
main = hspec $ do
  jobsSpec withPeer (withPeerTimeout (H.responseTimeoutMicro 150000))
  rehearsalSpec (loopbackManager (H.responseTimeoutMicro 150000))
  describe "POST /v1/files" $ do
    it "sends multipart purpose, filename and exact JSONL bytes and hands the returned ID to create" $ do
      seen <- newIORef []
      let peer req respond = do
            (params,files) <- parseRequestBody lbsBackEnd req
            let headers = W.requestHeaders req
            modifyIORef' seen ((W.requestMethod req, W.rawPathInfo req, lookup hAuthorization headers,
              lookup hContentType headers, params,
              [(key,fileName f,fileContentType f,fileContent f) | (key,f) <- files]) :)
            respond fileReply
      result <- withPeer peer $ \client -> uploadBatchInput client "requests 1.jsonl" jsonl
      result `shouldBe` Right (B.FileId "file-from-upload")
      fid <- either (fail . show) pure result
      B.encodeCreate (B.CreateBatch fid Nothing Nothing) `shouldBe` Right (object
        ["input_file_id" .= String "file-from-upload", "endpoint" .= String "/v1/responses",
         "completion_window" .= String "24h"])
      requests <- readIORef seen
      case requests of
        [(verb,path,auth,contentType,params,files)] -> do
          (verb,path,auth) `shouldBe` (methodPost,"/v1/files",Just "Bearer fixture-key")
          contentType `shouldSatisfy` maybe False (BS.isPrefixOf "multipart/form-data; boundary=")
          params `shouldBe` [("purpose","batch")]
          files `shouldBe` [("file","requests 1.jsonl","application/octet-stream",LBS.fromStrict jsonl)]
        _ -> expectationFailure "expected exactly one upload"
    it "sends the optional expiry fields and rejects invalid expiry or filename before upload" $ do
      seen <- newIORef []
      let peer req respond = do
            (params,_) <- parseRequestBody lbsBackEnd req
            modifyIORef' seen (sort params :)
            respond fileReply
      withPeer peer $ \client -> do
        uploadBatchInputWithExpiry client 3600 "in.jsonl" jsonl `shouldReturn` Right (B.FileId "file-from-upload")
        uploadBatchInputWithExpiry client 3599 "in.jsonl" jsonl >>= (`shouldSatisfy` invalidInput)
        uploadBatchInput client "bad\r\nname" jsonl >>= (`shouldSatisfy` invalidInput)
      readIORef seen `shouldReturn` [sort [("purpose","batch"),("expires_after[anchor]","created_at"),("expires_after[seconds]","3600")]]
    it "blocks the create handoff when a 200 upload reply explicitly reports file status error" $ do
      let failed = "{\"object\":\"file\",\"id\":\"file-err\",\"purpose\":\"batch\",\"bytes\":null,\"created_at\":1,\"filename\":\"in.jsonl\",\"status\":\"error\"}"
      withPeer (reply (W.responseLBS status200 [(hContentType,"application/json")] failed)) $ \client ->
        forM_ [uploadBatchInput client, uploadBatchInputWithExpiry client 3600] $ \upload -> do
          uploaded <- upload "in.jsonl" jsonl
          let create fid = B.encodeCreate (B.CreateBatch fid Nothing Nothing)
          fmap create uploaded `shouldSatisfy` invalidResponse
    it "rejects a successful upload reply without a usable file ID" $
      forM_ ["{}", "{\"object\":\"file\",\"id\":\"\"}", "{\"object\":\"batch\",\"id\":\"unexpected\"}"] $ \bad ->
        withPeer (reply (W.responseLBS status200 [] bad)) $ \client ->
          uploadBatchInput client "in.jsonl" jsonl >>= (`shouldSatisfy` invalidResponse)
  describe "GET /v1/files/{file_id}/content" $ do
    it "fetches the two IDs from a job reply, encoding each once and preserving split binary and empty content" $ do
      let job = "{\"id\":\"batch-1\",\"object\":\"batch\",\"endpoint\":\"/v1/responses\",\"input_file_id\":\"file-from-upload\",\"completion_window\":\"24h\",\"status\":\"cancelled\",\"created_at\":1,\"output_file_id\":\"out/α ?%#\",\"error_file_id\":\"err+2\"}"
      batch <- either fail pure (eitherDecodeStrict' (encodeUtf8 job))
      out <- maybe (fail "missing output file ID") pure (B.outputFileId batch)
      err <- maybe (fail "missing error file ID") pure (B.errorFileId batch)
      seen <- newIORef []
      let peer req respond = do
            body <- W.strictRequestBody req
            let path = W.rawPathInfo req
                headers = W.requestHeaders req
            modifyIORef' seen ((W.requestMethod req,path,W.rawQueryString req,body,
              lookup hAuthorization headers,lookup hAccept headers) :)
            if path == "/v1/files/out%2F%CE%B1%20%3F%25%23/content"
              then respond $ W.responseStream status200 [(hContentType,"application/octet-stream")] $ \write flush -> do
                write (byteString (BS.pack [0,255,10]))
                flush
                write (byteString (BS.pack [13,128]))
              else if path == "/v1/files/err%2B2/content"
                then respond (W.responseLBS status200 [] "")
                else respond (W.responseLBS status404 [] "")
      withPeer peer $ \client -> do
        getFileContent client out `shouldReturn` Right (BS.pack [0,255,10,13,128])
        getFileContent client err `shouldReturn` Right BS.empty
      let request path = (methodGet,path,"","",Just "Bearer fixture-key",Just "application/octet-stream")
      reverse <$> readIORef seen `shouldReturn` map request
        ["/v1/files/out%2F%CE%B1%20%3F%25%23/content","/v1/files/err%2B2/content"]
    it "passes downloaded error-file bytes directly to the pinned JSONL decoder" $ do
      let record = "{\"id\":\"row-2\",\"custom_id\":\"blue\",\"response\":null,\"error\":{\"code\":\"batch_expired\",\"message\":\"window expired\"}}\n"
      withPeer (reply (W.responseLBS status200 [(hContentType,"application/octet-stream")] record)) $ \client -> do
        downloaded <- getFileContent client (B.FileId "file-errors")
        bytes <- either (fail . show) pure downloaded
        J.decodeResults bytes `shouldBe` Right
          [J.ResultRow "row-2" (J.CustomId "blue") (J.RequestFailure "batch_expired" "window expired")]
    it "leaves a malformed result row intact for the pinned JSONL decoder" $ do
      let record = "{\"id\":\"row-1\",\"custom_id\":\"blue\",\"response\":null,\"error\":{\"code\":\"batch_expired\",\"message\":\"window expired\"}}\n{\n"
      withPeer (reply (W.responseLBS status200 [(hContentType,"application/octet-stream")] record)) $ \client -> do
        downloaded <- getFileContent client (B.FileId "file-errors")
        bytes <- either (fail . show) pure downloaded
        bytes `shouldBe` LBS.toStrict record
        case J.decodeResults bytes of
          Left rowError -> J.errorLine rowError `shouldBe` 2
          Right rows -> expectationFailure ("accepted malformed result rows: " ++ show rows)
    it "rejects an unsolicited 206 even when its prefix is a complete JSONL row" $ do
      let row = "{\"id\":\"r\",\"custom_id\":\"a\",\"response\":null,\"error\":{\"code\":\"batch_expired\",\"message\":\"expired\"}}\n"
          n = BS.length row
          range = B8.pack ("bytes 0-" ++ show (n - 1) ++ "/" ++ show (2 * n))
          headers = [(hContentRange,range),("x-request-id","req-partial")]
          peer req respond = case lookup hRange (W.requestHeaders req) of
            Nothing -> respond (W.responseLBS status206 headers (LBS.fromStrict row))
            Just _ -> respond (W.responseLBS status400 [] "unexpected Range")
      J.decodeResults row `shouldBe` Right
        [J.ResultRow "r" (J.CustomId "a") (J.RequestFailure "batch_expired" "expired")]
      withPeer peer $ \client -> getFileContent client (B.FileId "file-partial")
        `shouldReturn` Left (HttpError 206 (Just "req-partial") Nothing)
    it "reports an interrupted success body as a transport failure" $
      withPeer (reply (shortReply "200 OK")) $ \client ->
        timeout 5000000 (getFileContent client (B.FileId "cut")) `shouldReturn` Just (Left TransportError)
  describe "service errors" $ do
    it "preserves the status, request ID and typed service error for both operations" $ do
      let detail = R.mkErrorResponse (R.mkError (Just "fixture") "request failed" Nothing "invalid_request_error")
          err = "{\"error\":{\"type\":\"invalid_request_error\",\"message\":\"request failed\",\"param\":null,\"code\":\"fixture\"}}"
      forM_ [status400,status404,status429,status500] $ \status -> do
        let expected = HttpError (statusCode status) (Just "req-fixture") (Just detail)
            response = W.responseLBS status [("x-request-id","req-fixture")] err
        withPeer (reply response) $ \client -> do
          uploadBatchInput client "in.jsonl" jsonl `shouldReturn` Left expected
          getFileContent client (B.FileId "unavailable") `shouldReturn` Left expected
    it "preserves the error status and request ID on a truncated error body" $
      withPeer (reply (shortReply "429 Too Many Requests")) $ \client ->
        timeout 5000000 (getFileContent client (B.FileId "cut")) `shouldReturn` Just (Left (HttpError 429 (Just "req-cut") Nothing))
    it "retains error headers when the body cannot be decoded" $
      withPeer (reply (W.responseLBS status500 [("x-request-id","req-bad")] "bad JSON")) $ \client ->
        getFileContent client (B.FileId "bad") `shouldReturn` Left (HttpError 500 (Just "req-bad") Nothing)

reply :: W.Response -> W.Application
reply response req respond = W.strictRequestBody req >> respond response

-- Close the raw peer after seven bytes of an advertised 100-byte reply.
shortReply :: BS.ByteString -> W.Response
shortReply status = W.responseRaw (\_ send -> send
  ("HTTP/1.1 " <> status <> "\r\nContent-Length: 100\r\nConnection: close\r\nx-request-id: req-cut\r\n\r\npartial"))
  (W.responseLBS status500 [] "raw response unavailable")

invalidInput :: Either ClientError a -> Bool
invalidInput (Left (InvalidInput _)) = True
invalidInput _ = False

invalidResponse :: Either ClientError a -> Bool
invalidResponse (Left (InvalidResponse _)) = True
invalidResponse _ = False
