{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Batch.Client.Internal
  ( Client, ClientError(..), newClient, newClientWithManager, encodeSegment, send ) where

import Control.Exception (catch)
import Data.Aeson (decodeStrict')
import qualified Data.ByteString as BS
import Network.HTTP.Client
import qualified Network.HTTP.Client.Internal as HTTP
import Data.Text (Text)
import Data.Text.Encoding (encodeUtf8)
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Network.HTTP.Types (Status, hAuthorization, methodPost, urlEncode, statusCode, statusIsSuccessful)
import qualified OpenAI.Responses as R

data Client = Client Manager BS.ByteString

data ClientError
  = InvalidInput String
  | InvalidResponse String
  | HttpError Int (Maybe BS.ByteString) (Maybe R.ErrorResponse)
  | RequestTimedOut
  | PollTimedOut
  | TransportError
  deriving (Eq, Show)

newClient :: BS.ByteString -> IO Client
newClient key = do
  manager <- newManager tlsManagerSettings
  pure (newClientWithManager manager key)

newClientWithManager :: Manager -> BS.ByteString -> Client
newClientWithManager = Client

encodeSegment :: Text -> BS.ByteString
encodeSegment "." = "%2E"
encodeSegment ".." = "%2E%2E"
encodeSegment value = urlEncode True (encodeUtf8 value)

send :: Client -> (Status -> Bool) -> (Request -> IO Request) -> IO (Either ClientError BS.ByteString)
send (Client manager key) allowStatus prepare = exchange `catch` transportFailure
  where
    exchange = do
      base <- parseRequest "https://api.openai.com"
      request <- prepare base
        { requestHeaders = [(hAuthorization, "Bearer " <> key)]
        , redirectCount = 0
        , checkResponse = \_ _ -> pure ()
        }
      -- A reused connection may fail after the peer has accepted a POST.
      let transport | method request == methodPost = manager { HTTP.mRetryableException = const False }
                    | otherwise = manager
      withResponse request transport readReply
    readReply reply
      | not (allowStatus status) = pure (Left (httpError Nothing))
      | statusIsSuccessful status = Right <$> readBytes
      | otherwise = do
          -- Headers remain authoritative even when the error body is interrupted.
          let interrupted :: HttpException -> IO (Maybe R.ErrorResponse)
              interrupted _ = pure Nothing
          detail <- (decodeStrict' <$> readBytes) `catch` interrupted
          pure (Left (httpError detail))
      where
        status = responseStatus reply
        readBytes = BS.concat <$> brConsume (responseBody reply)
        httpError = HttpError (statusCode status) (lookup "x-request-id" (responseHeaders reply))
    transportFailure :: HttpException -> IO (Either ClientError BS.ByteString)
    transportFailure (HttpExceptionRequest _ ResponseTimeout) = pure (Left RequestTimedOut)
    transportFailure (HttpExceptionRequest _ ConnectionTimeout) = pure (Left RequestTimedOut)
    transportFailure _ = pure (Left TransportError)
