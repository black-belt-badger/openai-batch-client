{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Batch.Client.Files
  ( uploadBatchInput, uploadBatchInputWithExpiry, getFileContent ) where

import Control.Monad (unless, when)
import Data.Aeson (Value(String), eitherDecodeStrict', withObject, (.:))
import qualified Data.Aeson.KeyMap as KM
import Data.Aeson.Types (parseEither)
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as B
import Data.Char (isControl)
import qualified Data.Text as T
import Data.Text.Encoding (encodeUtf8)
import Network.HTTP.Client (Request(..), RequestBody(RequestBodyBS))
import Network.HTTP.Client.MultipartFormData
  (Part, formDataBody, partBS, partContentType, partFileRequestBody)
import Network.HTTP.Types (hAccept, methodPost, statusCode, urlEncode)
import OpenAI.Batch (FileId(..))
import OpenAI.Batch.Client.Internal

-- | Upload encoded JSONL bytes under a plain filename and return the service's file ID.
uploadBatchInput :: Client -> FilePath -> BS.ByteString -> IO (Either ClientError FileId)
uploadBatchInput client = upload client []

-- | Expire the uploaded input file this many seconds after creation.
uploadBatchInputWithExpiry :: Client -> Int -> FilePath -> BS.ByteString -> IO (Either ClientError FileId)
uploadBatchInputWithExpiry client seconds name bytes
  | seconds < 3600 || seconds > 2592000 = pure (Left (InvalidInput "expiry must be 3600..2592000 seconds"))
  | otherwise = upload client
      [partBS "expires_after[anchor]" "created_at", partBS "expires_after[seconds]" (B.pack (show seconds))]
      name bytes

upload :: Client -> [Part] -> FilePath -> BS.ByteString -> IO (Either ClientError FileId)
upload client expiry name bytes
  | null name || any unsafe name = pure (Left (InvalidInput "expected a plain multipart filename"))
  | otherwise = do
      let file = (partFileRequestBody "file" name (RequestBodyBS bytes))
            { partContentType = Just "application/octet-stream" }
      reply <- send client (const True) $ \req -> formDataBody (partBS "purpose" "batch" : file : expiry)
        req { method = methodPost, path = "/v1/files" }
      pure $ reply >>= \body -> case eitherDecodeStrict' body >>= parseEither uploadedId of
        Left err -> Left (InvalidResponse err)
        Right fileId -> Right fileId
  where
    unsafe c = isControl c || c `elem` ("/\\\"" :: String)
    uploadedId = withObject "uploaded file" $ \o -> do
      kind <- o .: "object"
      unless (kind == ("file" :: T.Text)) (fail "expected a file object")
      when (KM.lookup "status" o == Just (String "error")) (fail "uploaded file has status error")
      fileId@(FileId value) <- o .: "id"
      when (T.null value) (fail "empty uploaded file ID")
      pure fileId

-- | Fetch output or error bytes. Treat the opaque ID as a single URL path segment.
getFileContent :: Client -> FileId -> IO (Either ClientError BS.ByteString)
getFileContent client (FileId value)
  | T.null value = pure (Left (InvalidInput "empty file ID"))
  | otherwise = send client ((/= 206) . statusCode) $ \req -> pure req
      { path = "/v1/files/" <> segment <> "/content"
      , requestHeaders = (hAccept, "application/octet-stream") : requestHeaders req
      }
  where
    segment = case value of
      "." -> "%2E"
      ".." -> "%2E%2E"
      _ -> urlEncode True (encodeUtf8 value)
