{-# LANGUAGE OverloadedStrings #-}
module JobsSpec (jobsSpec) where

import Control.Concurrent
import Control.Exception (AsyncException(ThreadKilled), try)
import Control.Monad (forM_, void)
import Data.Aeson
import Data.Aeson.Types (Pair)
import qualified Data.ByteString as BS
import Data.IORef
import Data.Text (Text)
import Network.HTTP.Types
import qualified Network.Wai as W
import qualified OpenAI.Batch as B
import OpenAI.Batch.Client
import qualified OpenAI.Responses as R
import System.Timeout (timeout)
import Test.Hspec

job :: Text -> Text -> [Pair] -> Value
job ident state fields = object $
  ["object" .= String "batch", "id" .= ident, "endpoint" .= String "/v1/responses",
   "input_file_id" .= String "uploaded", "completion_window" .= String "24h",
   "status" .= state, "created_at" .= (1 :: Int)] ++ fields

json :: Value -> W.Response
json = W.responseLBS status200 [(hContentType,"application/json")] . encode

page :: [Value] -> Maybe Text -> Bool -> Value
page rows cursor more = object
  ["object" .= String "list","data" .= rows,"last_id" .= cursor,"has_more" .= more]

next :: IORef [a] -> a -> IO a
next ref fallback = atomicModifyIORef' ref $ \xs -> case xs of
  [] -> ([],fallback)
  x:rest -> (rest,x)

success :: Show e => Either e a -> IO a
success = either (fail . show) pure

type Peer = W.Application -> (Client -> IO ()) -> IO ()

jobsSpec :: Peer -> Peer -> Spec
jobsSpec withPeer withShortTimeout = describe "Batch job transport" $ do
  it "submits the uploaded ID and follows the returned opaque ID through retrieve and cancel" $ do
    seen <- newIORef []
    replies <- newIORef [object ["object" .= String "file","id" .= String "uploaded"],
      job "a/b ?" "validating" [],job "a/b ?" "in_progress" [],job "a/b ?" "cancelling" []]
    let peer req respond = do
          body <- W.strictRequestBody req
          let h = W.requestHeaders req
          modifyIORef' seen ((W.requestMethod req,W.rawPathInfo req,W.rawQueryString req,
            lookup hAuthorization h,lookup hAccept h,lookup hContentType h,body):)
          next replies Null >>= respond . json
    withPeer peer $ \client -> do
      fid <- uploadBatchInput client "rows.jsonl" "{}\n" >>= success
      created <- createBatch client (B.CreateBatch fid Nothing Nothing) >>= success
      let bid = B.batchId created
      B.status created `shouldBe` B.Validating
      fmap B.status <$> retrieveBatch client bid `shouldReturn` Right B.InProgress
      fmap B.status <$> cancelBatch client bid `shouldReturn` Right B.Cancelling
    requests <- reverse <$> readIORef seen
    case drop 1 requests of
      [(m,p,q,a,h,c,body),getReq,cancelReq] -> do
        let auth = Just "Bearer fixture-key"
            accept = Just "application/json"
        (m,p,q,a,h,c) `shouldBe` (methodPost,"/v1/batches","",auth,accept,accept)
        decode body `shouldBe` Just (object ["input_file_id" .= String "uploaded",
          "endpoint" .= String "/v1/responses","completion_window" .= String "24h"])
        getReq `shouldBe` (methodGet,"/v1/batches/a%2Fb%20%3F","",auth,accept,Nothing,"")
        cancelReq `shouldBe` (methodPost,"/v1/batches/a%2Fb%20%3F/cancel","",auth,accept,Nothing,"")
      _ -> expectationFailure "unexpected job request count"

  it "uses last_id and the original limit, retaining every job on the nonempty final page" $ do
    seen <- newIORef []
    let peer req respond = do
          body <- W.strictRequestBody req
          let q = W.queryString req
              h = W.requestHeaders req
          modifyIORef' seen ((W.requestMethod req,W.rawPathInfo req,q,body,
            lookup hAuthorization h,lookup hAccept h):)
          respond . json $ case lookup "after" q of
            Just (Just "start") -> page [job "x/y+" "completed" []] (Just "x/y+") True
            Just (Just "x/y+") -> page [job "z" "expired" [],job "q" "failed" []] (Just "q") False
            _ -> Null
    withPeer peer $ \client -> do
      rows <- listAllBatches client (B.ListOptions (Just (B.BatchId "start")) (Just 2)) >>= success
      map B.batchId rows `shouldBe` map B.BatchId ["x/y+","z","q"]
    reverse <$> readIORef seen `shouldReturn` [(methodGet,"/v1/batches",[("after",Just cursor),("limit",Just "2")],
      "",Just "Bearer fixture-key",Just "application/json") | cursor <- ["start","x/y+"]]

  it "stops on missing, empty, cyclic or unproductive continuation cursors" $ do
    let row = [job "job" "completed" []]
    forM_ [[page row Nothing True],[page row (Just "") True],[page [] (Just "fresh") True],
           [page row (Just "b") True,page row (Just "start") True]] $ \pages -> do
      remaining <- newIORef pages
      count <- newIORef (0 :: Int)
      let peer _ respond = modifyIORef' count (+1) >> next remaining Null >>= respond . json
      withPeer peer $ \client -> listAllBatches client (B.ListOptions (Just (B.BatchId "start")) Nothing)
        >>= (`shouldSatisfy` invalidReply)
      readIORef count `shouldReturn` length pages

  it "polls active states and preserves completed, validation-failed, expired and cancelled jobs" $ do
    let validation = object ["code" .= String "invalid_json","line" .= (2 :: Int)]
        partial = ["output_file_id" .= String "out","error_file_id" .= String "errors"]
        cases = [(["in_progress","finalizing"],"completed",B.Completed,[]),
                 (["validating"],"failed",B.Failed,["errors" .= object ["data" .= [validation]]]),
                 (["in_progress"],"expired",B.Expired,partial),
                 (["cancelling"],"cancelled",B.Cancelled,partial)]
    forM_ cases $ \(active,terminal,expected,fields) -> do
      calls <- newIORef []
      replies <- newIORef ([job "j" s [] | s <- active] ++ [job "j" terminal fields])
      let peer req respond = do
            modifyIORef' calls (W.rawPathInfo req :)
            next replies Null >>= respond . json
      withPeer peer $ \client -> do
        final <- pollBatch client (B.BatchId "j") (PollOptions 2000000 1000) >>= success
        B.status final `shouldBe` expected
        if expected == B.Failed
          then B.errors final `shouldBe` Just [B.JobError (Just "invalid_json") Nothing Nothing (Just 2)]
          else pure ()
        if expected `elem` [B.Expired,B.Cancelled]
          then (B.outputFileId final,B.errorFileId final) `shouldBe` (Just (B.FileId "out"),Just (B.FileId "errors"))
          else pure ()
      readIORef calls `shouldReturn` replicate (length active + 1) "/v1/batches/j"

  it "preserves service errors and request IDs for rejected create, missing job, rate limit and cancel conflict" $ do
    let detail = R.mkErrorResponse (R.mkError Nothing "fixture" Nothing "invalid_request_error")
        peer req respond = do
          void (W.strictRequestBody req)
          let status = case (W.requestMethod req,W.pathInfo req) of
                ("POST",["v1","batches"]) -> status400
                ("POST",_) -> status409
                ("GET",["v1","batches"]) -> status429
                _ -> status404
          respond (W.responseLBS status [("x-request-id","req-job")] (encode detail))
        expected n = Left (HttpError n (Just "req-job") (Just detail))
    withPeer peer $ \client -> do
      createBatch client (B.CreateBatch (B.FileId "in") Nothing Nothing) `shouldReturn` expected 400
      retrieveBatch client (B.BatchId "absent") `shouldReturn` expected 404
      listBatches client (B.ListOptions Nothing Nothing) `shouldReturn` expected 429
      cancelBatch client (B.BatchId "finished") `shouldReturn` expected 409
  it "never replays an accepted create when its pooled connection drops before reply" $ do
    connections <- newIORef []
    let peer req respond = do
          void (W.strictRequestBody req)
          modifyIORef' connections ((W.requestMethod req,W.remoteHost req):)
          if W.requestMethod req == methodGet
            then respond (json (job "warm" "completed" []))
            else respond (W.responseRaw (\_ _ -> pure ()) (W.responseLBS status500 [] ""))
    withPeer peer $ \client -> do
      void (retrieveBatch client (B.BatchId "warm") >>= success)
      timeout 3000000 (createBatch client (B.CreateBatch (B.FileId "uploaded") Nothing Nothing))
        `shouldReturn` Just (Left TransportError)
    requests <- reverse <$> readIORef connections
    case requests of
      [("GET",warm),("POST",submission)] -> submission `shouldBe` warm
      _ -> expectationFailure ("unexpected requests " ++ show requests)

  it "reports HTTP response timeout before the overall poll deadline" $ do
    let peer _ respond = threadDelay 500000 >> respond (json (job "j" "completed" []))
    withShortTimeout peer $ \client ->
      timeout 2000000 (pollBatch client (B.BatchId "j") (PollOptions 5000000 1000))
        `shouldReturn` Just (Left RequestTimedOut)

  it "uses PollTimedOut when the poll deadline expires before headers arrive" $ do
    let peer _ respond = threadDelay 500000 >> respond (json (job "j" "completed" []))
    withPeer peer $ \client ->
      timeout 2000000 (pollBatch client (B.BatchId "j") (PollOptions 100000 1000))
        `shouldReturn` Just (Left PollTimedOut)

  it "returns the full rate-limit error when its body completes before the poll deadline" $ do
    let body = "{\"error\":{\"type\":\"rate_limit_error\",\"message\":\"slow down\",\"code\":null,\"param\":null}}"
        detail = R.mkErrorResponse (R.mkError Nothing "slow down" Nothing "rate_limit_error")
        peer _ respond = respond (W.responseLBS status429 [("x-request-id","req-complete")] body)
    withPeer peer $ \client ->
      pollBatch client (B.BatchId "j") (PollOptions 2000000 1000)
        `shouldReturn` Left (HttpError 429 (Just "req-complete") (Just detail))

  it "rejects invalid input before sending and rejects malformed success replies" $ do
    calls <- newIORef (0 :: Int)
    let peer _ respond = modifyIORef' calls (+1) >> respond (json Null)
        invalid (Left (InvalidInput _)) = True
        invalid _ = False
    withPeer peer $ \client -> do
      listBatches client (B.ListOptions Nothing (Just 101)) >>= (`shouldSatisfy` invalid)
      cancelBatch client (B.BatchId "") >>= (`shouldSatisfy` invalid)
      createBatch client (B.CreateBatch (B.FileId "") Nothing Nothing) >>= (`shouldSatisfy` invalid)
      readIORef calls `shouldReturn` 0
      retrieveBatch client (B.BatchId "malformed") >>= (`shouldSatisfy` invalidReply)
      readIORef calls `shouldReturn` 1

  it "bounds polling sleep without another retrieval" $ do
    count <- newIORef (0 :: Int)
    let peer _ respond = modifyIORef' count (+1) >> respond (json (job "j" "in_progress" []))
    withPeer peer $ \client ->
      timeout 2000000 (pollBatch client (B.BatchId "j") (PollOptions 250000 5000000))
        `shouldReturn` Just (Left PollTimedOut)
    readIORef count `shouldReturn` 1

  let stalls =
        [ ("stalled success", "200 OK", [], PollTimedOut)
        , ("stalled rate limit", "429 Too Many Requests", ["x-request-id: req-stalled"], HttpError 429 (Just "req-stalled") Nothing)
        ]
  forM_ stalls $ \(scenario, status, headers, deadlineError) -> forM_ [False,True] $ \cancel ->
    it ((if cancel then "propagates caller interruption" else "returns the deadline diagnostic")
        ++ " and closes the socket for a " ++ scenario) $ do
      started <- newEmptyMVar
      closed <- newEmptyMVar
      finished <- newEmptyMVar
      let peer _ respond = respond $ W.responseRaw (\receive send -> do
            send (BS.intercalate "\r\n" (["HTTP/1.1 " <> status, "Content-Length: 1000"] ++ headers ++ ["", "{"]))
            putMVar started ()
            receive >>= putMVar closed) (W.responseLBS status500 [] "")
      withPeer peer $ \client -> do
        let budget = if cancel then 10000000 else 300000
        tid <- forkIO $ try (pollBatch client (B.BatchId "j") (PollOptions budget 1000)) >>= putMVar finished
        timeout 2000000 (takeMVar started) `shouldReturn` Just ()
        if cancel then killThread tid else pure ()
        timeout 2000000 (takeMVar finished) `shouldReturn`
          Just (if cancel then Left ThreadKilled else Right (Left deadlineError))
        timeout 2000000 (takeMVar closed) `shouldReturn` Just BS.empty

invalidReply :: Either ClientError a -> Bool
invalidReply (Left (InvalidResponse _)) = True
invalidReply _ = False
