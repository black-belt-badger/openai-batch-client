{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Batch.Client.Jobs
  ( createBatch, retrieveBatch, listBatches, cancelBatch, listAllBatches
  , PollOptions(..), pollBatch
  ) where

import Control.Concurrent (threadDelay)
import Data.Aeson (FromJSON, eitherDecodeStrict', encode)
import qualified Data.ByteString as BS
import qualified Data.Set as Set
import qualified Data.Text as T
import Data.Text.Encoding (encodeUtf8)
import Network.HTTP.Client
import Network.HTTP.Types
import qualified OpenAI.Batch as B
import OpenAI.Batch.Client.Internal
import System.Timeout (timeout)

createBatch :: Client -> B.CreateBatch -> IO (Either ClientError B.Batch)
createBatch client body
  | B.inputFile body == B.FileId "" = pure (Left (InvalidInput "empty input file ID"))
  | otherwise = execute client (B.Create body)

retrieveBatch :: Client -> B.BatchId -> IO (Either ClientError B.Batch)
retrieveBatch client = execute client . B.Retrieve

cancelBatch :: Client -> B.BatchId -> IO (Either ClientError B.Batch)
cancelBatch client = execute client . B.Cancel

listBatches :: Client -> B.ListOptions -> IO (Either ClientError B.BatchPage)
listBatches client = execute client . B.List

execute :: FromJSON a => Client -> B.Operation a -> IO (Either ClientError a)
execute client operation = case B.requestParts operation of
  Left err -> pure (Left (InvalidInput err))
  Right (B.RequestParts verb segments params payload)
    | any T.null segments || any (T.null . snd) params -> pure (Left (InvalidInput "empty batch ID"))
    | otherwise -> do
        result <- send client validStatus $ \req -> do
          let base = setQueryString [(encodeUtf8 k, Just (encodeUtf8 v)) | (k,v) <- params] req
                { method = case verb of B.GET -> methodGet; B.POST -> methodPost
                , path = "/v1/" <> BS.intercalate "/" (map encodeSegment segments)
                , requestHeaders = (hAccept, "application/json") : requestHeaders req
                }
          pure $ case payload of
            Nothing -> base
            Just body -> base { requestBody = RequestBodyLBS (encode body)
                              , requestHeaders = (hContentType, "application/json") : requestHeaders base }
        pure $ result >>= either (Left . InvalidResponse) Right . eitherDecodeStrict'
  where
    validStatus s = statusCode s == 200 || not (statusIsSuccessful s)

-- | Return jobs in service order. A continuation must supply a fresh cursor.
listAllBatches :: Client -> B.ListOptions -> IO (Either ClientError [B.Batch])
listAllBatches client initial = go initial (maybe Set.empty Set.singleton (B.after initial)) []
  where
    go options seen pages = do
      result <- listBatches client options
      case result of
        Left err -> pure (Left err)
        Right page
          | not (B.hasMore page) -> pure (Right (concat (reverse (B.jobs page : pages))))
          | Just cursor <- B.lastId page, cursor /= B.BatchId "", Set.notMember cursor seen
            , not (null (B.jobs page)) ->
              go options { B.after = Just cursor } (Set.insert cursor seen) (B.jobs page : pages)
          | otherwise -> pure (Left (InvalidResponse "invalid batch list continuation"))

data PollOptions = PollOptions { deadlineMicros :: Int, intervalMicros :: Int } deriving (Eq, Show)

-- | One wall-clock budget covers all retrievals and sleeps. Terminal job details
-- are returned intact. Caller cancellation propagates through the HTTP bracket.
pollBatch :: Client -> B.BatchId -> PollOptions -> IO (Either ClientError B.Batch)
pollBatch client bid options
  | deadlineMicros options <= 0 || intervalMicros options <= 0 =
      pure (Left (InvalidInput "poll deadline and interval must be positive"))
  | otherwise = maybe (Left PollTimedOut) id <$> timeout (deadlineMicros options) poll
  where
    poll = do
      result <- retrieveBatch client bid
      case result of
        Right job
          | B.batchId job /= bid -> pure (Left (InvalidResponse "unexpected batch ID during poll"))
          | B.status job `elem` [B.Validating, B.InProgress, B.Finalizing, B.Cancelling] ->
              threadDelay (intervalMicros options) >> poll
          | B.UnknownStatus _ <- B.status job -> pure (Left (InvalidResponse "unknown batch status during poll"))
        _ -> pure result
