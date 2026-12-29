# openai-batch-client

Upload a Batch JSONL input file and retrieve the bytes of a Batch output or
error file. The package uses the `FileId` type from `openai-batch-api`.

```haskell
import qualified Data.ByteString as BS
import qualified OpenAI.Batch as Batch
import OpenAI.Batch.Client

upload :: Client -> BS.ByteString -> IO (Either ClientError Batch.CreateBatch)
upload client jsonl = do
  file <- uploadBatchInput client "requests.jsonl" jsonl
  pure (fmap (\fid -> Batch.CreateBatch fid Nothing Nothing) file)

downloadOutput :: Client -> Batch.Batch -> IO (Maybe (Either ClientError BS.ByteString))
downloadOutput client job = traverse (getFileContent client) (Batch.outputFileId job)
```

Construct a client with `newClient apiKey`. Pass the bytes from
`OpenAI.Batch.JSONL.encodeInputs` to `uploadBatchInput`; it sends the filename
and bytes with multipart purpose `batch`. To set expiry on the input file, use
`uploadBatchInputWithExpiry client seconds filename bytes` (3,600–2,592,000
seconds from creation). Filenames are plain names, without path separators,
double quotes or control characters. An upload reply with file status `error`
returns `InvalidResponse` before the file ID can reach Batch create.

Use `getFileContent` with each returned output or error ID. A successful empty
file is `Right BS.empty`. The client buffers the entire file, preserving its
bytes for the caller's JSONL decoder. An unsolicited HTTP 206 returns
`HttpError 206` with the optional request ID, even if the partial body contains
a complete JSONL row. A non-success status gives `HttpError`
with the status, optional request ID and optional parsed service error.
Transport failures and invalid upload replies have separate error constructors.

Run `stack test`. With dependencies cached on Linux, run all tests over loopback
in an isolated network namespace:

```sh
unshare -Urn sh -ec 'ip link set lo up; stack --system-ghc --no-install-ghc --lock-file error-on-write test'
```
