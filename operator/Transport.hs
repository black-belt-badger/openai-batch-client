{-# LANGUAGE OverloadedStrings #-}
import Control.Monad (unless)
import Data.Aeson
import qualified Data.ByteString as BS
import qualified Data.ByteString.Char8 as C
import qualified Data.ByteString.Lazy.Char8 as L
import qualified Data.Map.Strict as Map
import qualified Data.Text as T
import Network.HTTP.Client
import Network.HTTP.Client.TLS
import Network.HTTP.Types.Status
import qualified OpenAI.Batch as B
import qualified OpenAI.Batch.Client as Client
import System.Environment
import System.Exit

fileText (B.FileId name) = name
batchText (B.BatchId name) = name

main :: IO ()
main = do
  args <- getArgs
  (route, action) <- case args of
    "hosted":rest -> pure (Nothing, rest)
    "loopback":portNumber:rest -> pure (Just (read portNumber), rest)
    _ -> die "invalid mode"
  key <- maybe (C.pack <$> getEnv "OPENAI_API_KEY") (const $ pure "fixture") route
  let settings = managerSetProxy noProxy tlsManagerSettings
      rewrite req = pure $ case route of
        Nothing -> req
        Just p -> req {secure=False,host="127.0.0.1",port=p}
  manager <- newManager settings {managerRetryableException=const False,managerModifyRequest=rewrite}
  let client = Client.newClientWithManager manager key
      checked response = response >>= either (const $ die "client request failed") pure
      job response = do
        j <- checked response
        L.putStrLn $ encode $ object ["id".=batchText (B.batchId j),"input".=fileText (B.inputFileId j),"endpoint".=B.endpoint j,
          "window".=B.completionWindow j,"status".=show (B.status j),"metadata".=B.jobMetadata j,
          "output".=fmap fileText (B.outputFileId j),"error".=fmap fileText (B.errorFileId j)]
      file = B.FileId . T.pack
      bid = B.BatchId . T.pack
  case action of
    ["upload"] -> do
      bytes <- BS.getContents
      checked (Client.uploadBatchInputWithExpiry client 172800 "batch.jsonl" bytes) >>= L.putStrLn . encode . fileText
    ["create",f,m] -> job $ Client.createBatch client (B.CreateBatch (file f) (Just $ Map.singleton "run" (T.pack m)) (Just 172800))
    ["retrieve",j] -> job $ Client.retrieveBatch client (bid j)
    ["cancel",j] -> job $ Client.cancelBatch client (bid j)
    ["content",f] -> checked (Client.getFileContent client (file f)) >>= BS.putStr
    ["delete",f] -> do
      req <- parseRequest "https://api.openai.com"
      r <- httpLbs req {method="DELETE",path="/v1/files/"<>C.pack f,redirectCount=0,
        requestHeaders=[("Authorization","Bearer "<>key)],checkResponse= \_ _ -> pure ()} manager
      unless (statusCode (responseStatus r)==200) $ die "delete failed"
      L.putStr $ responseBody r
    _ -> die "invalid operation"
