{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
module RehearsalSpec (rehearsalSpec) where

import Control.Concurrent (threadDelay)
import Control.Exception (try)
import Control.Monad (forM_, when)
import Data.Aeson (Value(..), eitherDecode, encode, object, (.=))
import qualified Data.Aeson.KeyMap as KeyMap
import Data.Aeson.Types (Pair)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.IORef
import Data.List (sort)
import Data.Text (Text)
import qualified Data.Text as Text
import Data.Text.Encoding (encodeUtf8)
import qualified Network.HTTP.Client as H
import qualified Network.HTTP.Client.Internal as HTTP
import Network.HTTP.Types
import qualified Network.Wai as W
import Network.Wai.Handler.Warp (testWithApplication)
import Network.Wai.Parse (FileInfo(..), lbsBackEnd, parseRequestBody)
import qualified OpenAI.Batch as B
import qualified OpenAI.Batch.Client as C
import qualified OpenAI.Batch.JSONL as J
import qualified OpenAI.Responses as R
import Rehearsal
import System.FilePath ((</>))
import System.IO.Temp (withSystemTempDirectory)
import Test.Hspec
import Text.Read (readMaybe)
import qualified Data.ByteString.Lazy.Char8 as LazyChar8

data Reply = JSON Status Value | FileContents LBS.ByteString | Dropped | TimedOut | Held
type Route = (Method, [Text])
type Script = [(Route, Reply)]

data Wire = Wire
  { route :: Route
  , authorization :: Maybe BS.ByteString
  , requestBody :: LBS.ByteString
  , multipartParams :: [(LBS.ByteString, LBS.ByteString)]
  } deriving (Eq, Show)

settings :: Settings
settings = Settings (J.CustomId "row-only") "rehearsal-001" 200000 12

fileCreatedAt, fileExpiresAt, jobCreatedAt :: Int
fileCreatedAt = 100000
fileExpiresAt = 272800
jobCreatedAt = 100100

input, output, errors :: B.FileId
input = B.FileId "file-input"
output = B.FileId "file-output"
errors = B.FileId "file-errors"

batch :: B.BatchId
batch = B.BatchId "batch-rehearsal"

upload, create, retrieve :: Route
upload = (methodPost, ["v1", "files"])
create = (methodPost, ["v1", "batches"])
retrieve = (methodGet, ["v1", "batches", "batch-rehearsal"])

content, deletion :: B.FileId -> Route
content (B.FileId name) = (methodGet, ["v1", "files", name, "content"])
deletion (B.FileId name) = (methodDelete, ["v1", "files", name])

ok :: [Pair] -> Reply
ok = JSON status200 . object

job :: Text -> [Pair] -> Reply
job status extra = ok $
  ["object" .= String "batch", "id" .= batch, "endpoint" .= String "/v1/responses",
   "input_file_id" .= input, "completion_window" .= String "24h", "status" .= status,
   "created_at" .= jobCreatedAt,
   "metadata" .= object ["rehearsal" .= marker settings]] ++ extra

submitted :: Script
submitted =
  [(upload, ok ["object" .= String "file", "id" .= input, "created_at" .= fileCreatedAt,
                "expires_at" .= fileExpiresAt]), (create, job "validating" [])]

deleted :: B.FileId -> Reply
deleted fid = ok ["object" .= String "file", "id" .= fid, "deleted" .= True]

resultRow :: Text -> Text -> LBS.ByteString
resultRow key status = encode (object
  ["id" .= String "row-response", "custom_id" .= key, "error" .= Null,
   "response" .= object ["status_code" .= (200 :: Int), "request_id" .= String "req-local",
     "body" .= object ["id" .= String "response-local", "object" .= String "response",
       "model" .= String "fixture-model", "status" .= status, "access_programs" .= Null,
       "created_at" .= (100102 :: Int), "error" .= Null, "incomplete_details" .= Null,
       "instructions" .= Null, "tools" .= ([] :: [Value]), "output" .= ([] :: [Value]),
       "parallel_tool_calls" .= True, "metadata" .= object [], "tool_choice" .= String "auto",
       "temperature" .= (1 :: Int), "top_p" .= (1 :: Int)]]]) <> "\n"

errorRow :: LBS.ByteString
errorRow = "{\"id\":\"row-error\",\"custom_id\":\"row-only\",\"response\":null,\"error\":{\"code\":\"cancelled\",\"message\":\"cancelled\"}}\n"

-- The script records all requests, including unwanted retries or guessed IDs.
withScript :: (Int -> IO H.Manager) -> Script
           -> (FilePath -> IO Runtime -> IO [Wire] -> IO ()) -> IO ()
withScript manager script = withObservedScript manager script (\_ _ -> pure ())

withObservedScript :: (Int -> IO H.Manager) -> Script -> (FilePath -> Route -> IO ())
                   -> (FilePath -> IO Runtime -> IO [Wire] -> IO ()) -> IO ()
withObservedScript manager script observe test = withSystemTempDirectory "batch-rehearsal" $ \directory -> do
  let receiptDirectory = directory </> "receipt"
  remaining <- newIORef script
  seen <- newIORef []
  let peer req respond = do
        let actual = (W.requestMethod req, W.pathInfo req)
        (body, params) <- if actual == upload
          then do
            (params, files) <- parseRequestBody lbsBackEnd req
            pure (mconcat [fileContent fi | (field, fi) <- files, field == "file"],
                  [(LBS.fromStrict key, LBS.fromStrict value) | (key, value) <- params])
          else do
            body <- W.strictRequestBody req
            pure (body, [])
        atomicModifyIORef' seen $ \previous ->
          (Wire actual (lookup hAuthorization (W.requestHeaders req)) body params : previous, ())
        observe receiptDirectory actual
        scripted <- atomicModifyIORef' remaining $ \expected -> case expected of
          (next, answer) : rest | next == actual -> (rest, Just answer)
          _ -> (expected, Nothing)
        case scripted of
          Just TimedOut -> threadDelay 500000 >> respond (W.responseLBS status200 [] "{}")
          Just Held -> threadDelay 1500000 >> respond (W.responseLBS status200 [] "{}")
          answer -> respond $ case answer of
            Just (JSON status value) -> W.responseLBS status [(hContentType, "application/json")] (encode value)
            Just (FileContents bytes) -> W.responseLBS status200 [] bytes
            Just Dropped -> W.responseRaw (\_ _ -> pure ()) (W.responseLBS status500 [] "")
            _ -> W.responseLBS status500 [] "unexpected operation"
  testWithApplication (pure peer) $ \port -> do
    let fresh = do
          shared <- manager port
          let oneShot = shared {HTTP.mRetryableException = const False}
          pure (Runtime (C.newClientWithManager oneShot "fixture-key") (pure jobCreatedAt)
            (deleteOnLoopback oneShot port))
    test receiptDirectory fresh (reverse <$> readIORef seen)
  map fst <$> readIORef remaining `shouldReturn` []

deleteOnLoopback :: H.Manager -> Int -> B.FileId -> IO (Either String Value)
deleteOnLoopback manager port (B.FileId name) = do
  base <- H.parseRequest ("http://127.0.0.1:" ++ show port)
  let request = base
        { H.method = methodDelete
        , H.path = "/v1/files/" <> urlEncode True (encodeUtf8 name)
        , H.requestHeaders = [(hAuthorization, "Bearer fixture-key")]
        , H.redirectCount = 0
        , H.checkResponse = \_ _ -> pure ()
        }
  result <- try (H.httpLbs request manager)
  pure $ case result of
    Left (_ :: H.HttpException) -> Left "deletion reply lost"
    Right reply
      | H.responseStatus reply == status200 -> eitherDecode (H.responseBody reply)
      | otherwise -> Left ("deletion HTTP " ++ show (statusCode (H.responseStatus reply)))
rehearsalSpec :: (H.ResponseTimeout -> Int -> IO H.Manager) -> Spec
rehearsalSpec manager = describe "offline candidate operator rehearsal" $ do
  let normalManager = manager (H.responseTimeoutMicro 150000)
      run = withScript normalManager
      withStart script action = run (submitted ++ script) $ \directory fresh seen -> do
        starter <- fresh
        start settings starter directory `shouldReturn` Right batch
        restarted <- fresh
        action directory restarted seen
      files = ["output_file_id" .= output, "error_file_id" .= errors]
      outcome = Outcome B.Completed True [(input, Right ()), (output, Right ())]
      finalFiles = [(content output, FileContents (resultRow "row-only" "completed")),
                    (deletion input, deleted input), (deletion output, deleted output)]
  it "restarts from a durable job receipt with one upload and one create, and deduplicates results and cleanup" $
    withStart ([(retrieve, job "completed" ["output_file_id" .= output, "error_file_id" .= output])]
               ++ finalFiles) $ \directory runtime seen -> do
      readReceipt directory `shouldReturn` Right
        (Receipt (customId settings) (marker settings) (deadline settings) 10
          (Just input) (Just batch) [] [])
      resume settings runtime directory `shouldReturn` Right outcome
      readReceipt directory `shouldReturn` Right
        (Receipt (customId settings) (marker settings) (deadline settings) 6
          (Just input) (Just batch) [output] [output,input])
      requests <- seen
      map route requests `shouldBe` map fst submitted ++ [retrieve] ++ map fst finalFiles
      map authorization requests `shouldBe` replicate 6 (Just "Bearer fixture-key")
      case requests of
        first : second : _ -> do
          sort (multipartParams first) `shouldBe`
            [("expires_after[anchor]", "created_at"),
             ("expires_after[seconds]", "172800"), ("purpose", "batch")]
          let lifetime = lookup "expires_after[seconds]" (multipartParams first) >>= readMaybe . LazyChar8.unpack
          fmap (+ fileCreatedAt) lifetime `shouldBe` Just fileExpiresAt
          fmap (+ jobCreatedAt) lifetime `shouldNotBe` Just fileExpiresAt
          lifetime `shouldSatisfy` maybe False (> 86400)
          case eitherDecode (requestBody first) of
            Right (Object batchInput) -> do
              KeyMap.lookup "url" batchInput `shouldBe` Just (String "/v1/responses")
              KeyMap.lookup "custom_id" batchInput `shouldBe` Just (String "row-only")
              case KeyMap.lookup "body" batchInput of
                Just (Object payload) -> do
                  KeyMap.lookup "store" payload `shouldBe` Just (Bool False)
                  KeyMap.lookup "tools" payload `shouldBe` Nothing
                _ -> expectationFailure "missing Responses input body"
            _ -> expectationFailure "expected one JSONL object"
          J.decodeInputs (LBS.toStrict (requestBody first)) `shouldBe` Right
            [J.InputRow (customId settings) ((R.textCreate "fixture-model" "Reply with blue")
              {R.createResponseStore = R.Present (Just False)})]
          eitherDecode (requestBody second) `shouldBe` Right (object
            ["input_file_id" .= input, "endpoint" .= String "/v1/responses",
             "completion_window" .= String "24h", "metadata" .= object ["rehearsal" .= marker settings],
             "output_expires_after" .= object ["anchor" .= String "created_at", "seconds" .= (172800 :: Int)]])
        _ -> expectationFailure "missing upload and create"
  it "persists the debit and file claims before each transport reply" $ do
    observations <- newIORef []
    let observe directory actual =
          when (actual `elem` [create,content output,deletion input,deletion output]) $ do
            saved <- readReceipt directory
            let snapshot r = (requestsLeft r, inputId r, jobId r, startedDownloads r, startedDeletions r)
            modifyIORef' observations ((actual, snapshot <$> saved):)
    withObservedScript normalManager
      (submitted ++ [(retrieve, job "completed" ["output_file_id" .= output])] ++ finalFiles) observe $
      \directory fresh _ -> do
        runtime <- fresh
        start settings runtime directory `shouldReturn` Right batch
        restarted <- fresh
        resume settings restarted directory `shouldReturn` Right outcome
    reverse <$> readIORef observations `shouldReturn`
      [(create, Right (10,Just input,Nothing,[],[])),
       (content output, Right (8,Just input,Just batch,[output],[])),
       (deletion input, Right (7,Just input,Just batch,[output],[input])),
       (deletion output, Right (6,Just input,Just batch,[output],[output,input]))]
  it "keeps a dropped create unresolved across restart without resubmitting" $
    run (take 1 submitted ++ [(create, Dropped)]) $ \directory fresh seen -> do
      runtime <- fresh
      start settings runtime directory `shouldReturn` Left (RequestFailed C.TransportError)
      restarted <- fresh
      resume settings restarted directory `shouldReturn` Left CreateUnconfirmed
      start settings restarted directory `shouldReturn` Left InvalidReceipt
      fmap route <$> seen `shouldReturn` [upload,create]
  it "refuses corrupted or mismatched receipts without requesting a job" $
    withStart [] $ \directory runtime seen -> do
      let wrong = settings {marker = "foreign"}
      resume wrong runtime directory `shouldReturn` Left InvalidReceipt
      LBS.writeFile (directory </> "receipt.json") "{truncated"
      resume settings runtime directory `shouldReturn` Left InvalidReceipt
      fmap route <$> seen `shouldReturn` [upload,create]
  it "rejects a receipt that claims a known job but retains its entire starting budget" $
    withStart [] $ \directory runtime seen -> do
      saved <- readReceipt directory >>= either (fail . show) pure
      LBS.writeFile (directory </> "receipt.json") (encode saved {requestsLeft = requestLimit settings})
      resume settings runtime directory `shouldReturn` Left InvalidReceipt
      fmap route <$> seen `shouldReturn` [upload,create]
  forM_ [("input_file_id" .= String "wrong"), ("id" .= String "wrong"),
         ("metadata" .= object ["rehearsal" .= String "wrong"])] $ \field ->
    it ("stops on the wrong job linkage: " ++ show field) $
      withStart [(retrieve, job "completed" [field])] $ \directory runtime seen -> do
        resume settings runtime directory `shouldReturn` Left JobMismatch
        fmap route <$> seen `shouldReturn` [upload,create,retrieve]
  it "leaves a retrieve unresolved if its completed reply arrives at the synthetic deadline" $ do
    now <- newIORef (deadline settings - 1)
    let advance _ actual =
          if actual == retrieve then writeIORef now (deadline settings) else pure ()
    withObservedScript normalManager (submitted ++ [(retrieve, job "completed" files)]) advance $
      \directory fresh seen -> do
        runtime <- fresh
        start settings runtime directory `shouldReturn` Right batch
        restarted <- fresh
        resume settings restarted {clock = readIORef now} directory `shouldReturn` Left DeadlineReached
        fmap jobId <$> readReceipt directory `shouldReturn` Right (Just batch)
        fmap route <$> seen `shouldReturn` [upload,create,retrieve]
  it "interrupts a held retrieve at the remaining deadline before the transport timeout" $
    withScript (manager H.responseTimeoutNone) (submitted ++ [(retrieve, Held)]) $ \directory fresh seen -> do
      runtime <- fresh
      start settings runtime directory `shouldReturn` Right batch
      restarted <- fresh
      resume settings restarted {clock = pure (deadline settings - 1)} directory
        `shouldReturn` Left DeadlineReached
      fmap jobId <$> readReceipt directory `shouldReturn` Right (Just batch)
      fmap route <$> seen `shouldReturn` [upload,create,retrieve]
  it "halts at the persisted request ceiling without a second retrieve" $
    run (submitted ++ [(retrieve, job "in_progress" [])]) $ \directory fresh seen -> do
      runtime <- fresh
      let limited = settings {requestLimit = 3}
      start limited runtime directory `shouldReturn` Right batch
      restarted <- fresh
      resume limited restarted directory `shouldReturn` Left RequestLimitReached
      fmap requestsLeft <$> readReceipt directory `shouldReturn` Right 0
      fmap route <$> seen `shouldReturn` [upload,create,retrieve]
  forM_ [("unknown", job "future" [], UnknownStatus "future"),
         ("timeout", TimedOut, RequestFailed C.RequestTimedOut),
         ("rate limit", JSON status429 Null, RequestFailed (C.HttpError 429 Nothing Nothing))] $
    \(label, answer, expected) ->
      it ("records " ++ label ++ " without retry or provisional cleanup") $
        withStart [(retrieve, answer)] $ \directory runtime seen -> do
          resume settings runtime directory `shouldReturn` Left expected
          fmap jobId <$> readReceipt directory `shouldReturn` Right (Just batch)
          fmap route <$> seen `shouldReturn` [upload,create,retrieve]
  forM_ [("failed", B.Failed), ("expired", B.Expired), ("cancelled", B.Cancelled)] $ \(tag,status) ->
    it ("reconciles partial files after " ++ Text.unpack tag ++ " without declaring success") $
      withStart ([(retrieve, job "cancelling" []),(retrieve, job tag files),
        (content output, FileContents (resultRow "row-only" "completed")),
        (content errors, FileContents (if status == B.Cancelled then "" else errorRow))]
        ++ [(deletion fid, deleted fid) | fid <- [input,output,errors]]) $
        \directory runtime seen -> do
          resume settings runtime directory `shouldReturn`
            Right (Outcome status False [(fid, Right ()) | fid <- [input,output,errors]])
          fmap route <$> seen `shouldReturn`
            [upload,create,retrieve,retrieve,content output,content errors,deletion input,deletion output,deletion errors]
  forM_ [("wrong custom ID", "another-row", "completed"), ("incomplete nested response", "row-only", "incomplete")] $
    \(label, key, status) -> it ("rejects " ++ label ++ " as job success") $
      withStart [(retrieve, job "completed" ["output_file_id" .= output]),
        (content output, FileContents (resultRow key status)),
        (deletion input, deleted input),(deletion output, deleted output)] $
        \directory runtime _ -> resume settings runtime directory `shouldReturn`
          Right outcome {rowCompleted = False}
  it "does not fetch an output again after its first reply is lost" $
    withStart [(retrieve, job "completed" ["output_file_id" .= output]),
               (content output, Dropped), (retrieve, job "completed" ["output_file_id" .= output])] $
      \directory runtime seen -> do
        let failReason = Left (RequestFailed C.TransportError)
        resume settings runtime directory `shouldReturn` failReason
        resume settings runtime directory `shouldReturn` Left (AlreadyAttempted output)
        fmap route <$> seen `shouldReturn` [upload,create,retrieve,content output,retrieve]
  it "does not delete an input again after restarting with an unresolved deletion" $
    run (submitted ++ [(retrieve, job "failed" []),(deletion input, Dropped),(retrieve, job "failed" [])]) $
      \directory fresh seen -> do
        runtime <- fresh
        start settings runtime directory `shouldReturn` Right batch
        resume settings runtime directory `shouldReturn`
          Right (Outcome B.Failed False [(input, Left "deletion reply lost")])
        restarted <- fresh
        resume settings restarted directory `shouldReturn` Left (AlreadyAttempted input)
        fmap route <$> seen `shouldReturn` [upload,create,retrieve,deletion input,retrieve]
  forM_ [("wrong reply ID", deleted errors), ("false receipt", ok ["object" .= String "file", "id" .= output,
           "deleted" .= False]), ("missed reply", Dropped), ("not found", JSON status404 Null),
           ("rate limit", JSON status429 Null)] $ \(label, answer) ->
    it ("leaves deletion unresolved on " ++ label ++ " without repeating it") $
      withStart ([(retrieve, job "completed" ["output_file_id" .= output])] ++
        take 2 finalFiles ++ [(deletion output,answer)]) $ \directory runtime seen -> do
          result <- resume settings runtime directory
          case result of
            Right (Outcome B.Completed True [(actualInput, Right ()), (actualOutput, Left _)]) ->
              (actualInput,actualOutput) `shouldBe` (input,output)
            other -> expectationFailure ("expected unresolved output deletion: " ++ show other)
          fmap route <$> seen `shouldReturn` [upload,create,retrieve,content output,deletion input,deletion output]
  it "never attempts deletion of an unowned ID" $
    confirmDeletion mempty (\_ -> fail "unowned file reached transport") output
      `shouldReturn` Left "file ownership unresolved"
