{-# LANGUAGE OverloadedStrings #-}
module OpenAI.Batch.Client.Internal
  ( Client, ClientError(..), newClient, newClientWithManager, send ) where

import Control.Exception (catch)
import Data.Aeson (decodeStrict')
import qualified Data.ByteString as BS
import Network.HTTP.Client
import Network.HTTP.Client.TLS (tlsManagerSettings)
import Network.HTTP.Types (hAuthorization, statusCode, statusIsSuccessful)
import qualified OpenAI.Responses as R

data Client = Client Manager BS.ByteString

data ClientError
  = InvalidInput String
  | InvalidResponse String
  | HttpError Int (Maybe BS.ByteString) (Maybe R.ErrorResponse)
  | TransportError
  deriving (Eq, Show)

newClient :: BS.ByteString -> IO Client
newClient key = do
  manager <- newManager tlsManagerSettings
  pure (newClientWithManager manager key)

newClientWithManager :: Manager -> BS.ByteString -> Client
newClientWithManager = Client

send :: Client -> (Request -> IO Request) -> IO (Either ClientError BS.ByteString)
send (Client manager key) prepare = exchange `catch` transportFailure
  where
    exchange = do
      base <- parseRequest "https://api.openai.com"
      request <- prepare base
        { requestHeaders = [(hAuthorization, "Bearer " <> key)]
        , redirectCount = 0
        , checkResponse = \_ _ -> pure ()
        }
      withResponse request manager $ \reply -> do
        let status = responseStatus reply
            readBytes = BS.concat <$> brConsume (responseBody reply)
            httpError = HttpError (statusCode status) (lookup "x-request-id" (responseHeaders reply))
        if statusIsSuccessful status
          then Right <$> readBytes
          else do
            -- Headers remain authoritative even when the error body is interrupted.
            let interrupted :: HttpException -> IO (Maybe R.ErrorResponse)
                interrupted _ = pure Nothing
            detail <- (decodeStrict' <$> readBytes) `catch` interrupted
            pure (Left (httpError detail))
    transportFailure :: HttpException -> IO (Either ClientError BS.ByteString)
    transportFailure _ = pure (Left TransportError)
