{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE OverloadedStrings #-}
module Rehearsal
  ( Settings(..), Runtime(..), Receipt(..), Stop(..), Outcome(..)
  , start, resume, readReceipt, confirmDeletion
  ) where

import Control.Monad (unless, when)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Except
import Data.Aeson (FromJSON, ToJSON, Value, eitherDecodeStrict', encode, withObject, (.:))
import Data.Aeson.Types (parseEither)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Lazy as LBS
import Data.IORef (IORef, newIORef, readIORef, writeIORef)
import Data.List (nub)
import qualified Data.Map.Strict as Map
import Data.Maybe (catMaybes)
import qualified Data.Set as Set
import Data.Text (Text)
import qualified Data.Text as Text
import GHC.Generics (Generic)
import qualified OpenAI.Batch as B
import qualified OpenAI.Batch.Client as C
import qualified OpenAI.Batch.JSONL as J
import qualified OpenAI.Responses as R
import System.Directory (createDirectory, renameFile)
import System.FilePath ((</>))
import System.IO.Error (tryIOError)

data Settings = Settings
  { customId :: J.CustomId
  , marker :: Text
  , deadline :: Int
  , requestLimit :: Int
  }

data Runtime = Runtime
  { client :: C.Client
  , clock :: IO Int
  , deleteFile :: B.FileId -> IO (Either String Value)
  }

data Receipt = Receipt
  { receiptCustomId :: J.CustomId
  , receiptMarker :: Text
  , receiptDeadline :: Int
  , requestsLeft :: Int
  , inputId :: Maybe B.FileId
  , jobId :: Maybe B.BatchId
  , startedDownloads :: [B.FileId]
  , startedDeletions :: [B.FileId]
  } deriving (Eq, Show, Generic)

instance FromJSON Receipt
instance ToJSON Receipt

data Stop
  = InvalidReceipt | CreateUnconfirmed | JobMismatch | DeadlineReached
  | RequestLimitReached | UnknownStatus Text | RequestFailed C.ClientError
  | InvalidInput J.RowError | InvalidResults J.RowError | AlreadyAttempted B.FileId
  deriving (Eq, Show)

data Outcome = Outcome
  { terminalStatus :: B.Status
  , rowCompleted :: Bool
  , cleanup :: [(B.FileId, Either String ())]
  } deriving (Eq, Show)

type Driver = ExceptT Stop IO

receiptPath :: FilePath -> FilePath
receiptPath directory = directory </> "receipt.json"

readReceipt :: FilePath -> IO (Either Stop Receipt)
readReceipt directory = runExceptT $ do
  bytes <- checkedIO (BS.readFile (receiptPath directory))
  either (const (throwE InvalidReceipt)) pure (eitherDecodeStrict' bytes)

checkedIO :: IO a -> Driver a
checkedIO action = ExceptT $ either (const (Left InvalidReceipt)) Right <$> tryIOError action

persist :: FilePath -> IORef Receipt -> Receipt -> Driver ()
persist directory ref current = checkedIO $ do
  let pending = directory </> "receipt.next"
  LBS.writeFile pending (encode current)
  renameFile pending (receiptPath directory)
  writeIORef ref current

-- Persist the debit and any file claim before making the request. A restarted
-- driver refuses to replay an attempt whose result was never committed.
debit :: Runtime -> FilePath -> IORef Receipt -> (Receipt -> Either Stop Receipt) -> Driver Receipt
debit runtime directory ref claim = do
  now <- liftIO (clock runtime)
  current <- liftIO (readIORef ref)
  when (now >= receiptDeadline current) (throwE DeadlineReached)
  when (requestsLeft current <= 0) (throwE RequestLimitReached)
  next <- either throwE pure (claim current)
  let debited = next {requestsLeft = requestsLeft current - 1}
  persist directory ref debited
  pure debited

request :: IO (Either C.ClientError a) -> Driver a
request = ExceptT . fmap (either (Left . RequestFailed) Right)

noClaim :: Receipt -> Either Stop Receipt
noClaim = Right

start :: Settings -> Runtime -> FilePath -> IO (Either Stop B.BatchId)
start settings runtime directory = runExceptT $ do
  bytes <- either (throwE . InvalidInput) pure $
    J.encodeInputs [J.InputRow (customId settings) payload]
  checkedIO (createDirectory directory)
  let empty = Receipt (customId settings) (marker settings) (deadline settings)
        (requestLimit settings) Nothing Nothing [] []
  ref <- liftIO (newIORef empty)
  persist directory ref empty
  _ <- debit runtime directory ref noClaim
  fid <- request (C.uploadBatchInputWithExpiry (client runtime) 172800 "rehearsal.jsonl" bytes)
  uploaded <- liftIO (readIORef ref)
  persist directory ref uploaded {inputId = Just fid}
  submitting <- debit runtime directory ref noClaim
  -- With a spent create and no job ID, the receipt is deliberately unresolved.
  job <- request (C.createBatch (client runtime)
    (B.CreateBatch fid (Just (Map.singleton "rehearsal" (marker settings))) (Just 172800)))
  unless (matches settings fid (B.batchId job) job) (throwE JobMismatch)
  persist directory ref submitting {jobId = Just (B.batchId job)}
  pure (B.batchId job)
  where
    payload = (R.textCreate "fixture-model" "Reply with blue")
      {R.createResponseStore = R.Present (Just False)}

matches :: Settings -> B.FileId -> B.BatchId -> B.Batch -> Bool
matches settings fid bid job =
  let B.BatchId name = bid in not (Text.null name) && B.batchId job == bid
  && B.inputFileId job == fid && B.endpoint job == "/v1/responses"
  && B.completionWindow job == "24h"
  && (B.jobMetadata job >>= Map.lookup "rehearsal") == Just (marker settings)

resume :: Settings -> Runtime -> FilePath -> IO (Either Stop Outcome)
resume settings runtime directory = runExceptT $ do
  saved <- ExceptT (readReceipt directory)
  unless (receiptCustomId saved == customId settings && receiptMarker saved == marker settings
          && receiptDeadline saved == deadline settings
          && requestsLeft saved >= 0 && requestsLeft saved <= requestLimit settings)
    (throwE InvalidReceipt)
  (fid, bid) <- maybe (throwE CreateUnconfirmed) pure ((,) <$> inputId saved <*> jobId saved)
  let B.FileId fileName = fid
      B.BatchId batchName = bid
  when (Text.null fileName || Text.null batchName) (throwE InvalidReceipt)
  ref <- liftIO (newIORef saved)
  job <- poll ref fid bid
  let results = nub (catMaybes [B.outputFileId job, B.errorFileId job])
      owned = nub (fid : results)
  rows <- concat <$> traverse (download ref) results
  let report = J.reconcile (Set.singleton (customId settings)) rows
      success = case J.result <$> Map.lookup (customId settings) (J.matched report) of
        Just (J.Success _ _ response) -> R.responseStatus response == R.Present R.ResponseStatusCompleted
        _ -> False
      complete = B.status job == B.Completed && success
        && all Set.null [J.missing report, J.duplicates report, J.unexpected report]
  removed <- traverse (remove ref (Set.fromList owned)) owned
  pure (Outcome (B.status job) complete removed)
  where
    poll ref fid bid = do
      _ <- debit runtime directory ref noClaim
      job <- request (C.retrieveBatch (client runtime) bid)
      unless (matches settings fid bid job) (throwE JobMismatch)
      case B.status job of
        B.UnknownStatus status -> throwE (UnknownStatus status)
        B.Completed -> pure job
        B.Failed -> pure job
        B.Expired -> pure job
        B.Cancelled -> pure job
        _ -> poll ref fid bid
    download ref fid = do
      _ <- debit runtime directory ref $ \r -> do
        when (fid `elem` startedDownloads r) (Left (AlreadyAttempted fid))
        pure r {startedDownloads = fid : startedDownloads r}
      bytes <- request (C.getFileContent (client runtime) fid)
      either (throwE . InvalidResults) pure (J.decodeResults bytes)
    remove ref owned fid = do
      _ <- debit runtime directory ref $ \r -> do
        when (fid `elem` startedDeletions r) (Left (AlreadyAttempted fid))
        pure r {startedDeletions = fid : startedDeletions r}
      result <- liftIO (confirmDeletion owned (deleteFile runtime) fid)
      pure (fid, result)

confirmDeletion :: Set.Set B.FileId -> (B.FileId -> IO (Either String Value)) -> B.FileId
                -> IO (Either String ())
confirmDeletion owned send fid@(B.FileId name)
  | Set.notMember fid owned || Text.null name = pure (Left "file ownership unresolved")
  | otherwise = fmap (>>= parseEither check) (send fid)
  where
    check = withObject "deleted file" $ \obj -> do
      kind <- obj .: "object"
      replyId <- obj .: "id"
      deleted <- obj .: "deleted"
      unless (kind == ("file" :: Text) && replyId == fid && deleted) $
        fail "deletion reply did not confirm the requested file"
