# openai-batch-client

Submit, retrieve, list and cancel Responses batches. Upload JSONL input and
download output or error files using the types from `openai-batch-api`.

```haskell
import qualified Data.ByteString as BS
import qualified OpenAI.Batch as Batch
import OpenAI.Batch.Client

submit :: Client -> BS.ByteString -> IO (Either ClientError Batch.Batch)
submit client jsonl = do
  file <- uploadBatchInput client "requests.jsonl" jsonl
  case file of
    Left err -> pure (Left err)
    Right fid -> createBatch client (Batch.CreateBatch fid Nothing Nothing)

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

Use `retrieveBatch` and `cancelBatch` with the returned `Batch.batchId`. Both
return the service job, including any partial result file IDs. A dropped
create reply leaves submission uncertain. The transport disables automatic
POST retries on pooled connections.

`listBatches` fetches one page. `listAllBatches client (Batch.ListOptions Nothing
(Just 50))` follows continuation cursors and returns jobs in service order.
An invalid continuation yields `InvalidResponse`.

`pollBatch client bid (PollOptions 30000000 1000000)` checks immediately and
then at one-second intervals, with a 30-second budget for the whole operation.
It returns the completed, failed, expired or cancelled job, preserving service
diagnostics and partial file IDs. An unknown status yields `InvalidResponse`.
If the poll deadline expires while reading an HTTP error body, the result
retains the received status and optional request ID in `HttpError`. A deadline
before error headers arrive, during a successful retrieval, or during a sleep
yields `PollTimedOut`. HTTP transport timeouts yield
`RequestTimedOut`. Rate limits and cancellation conflicts carry the HTTP status
and any request ID. Caller cancellation propagates and releases the connection.

Run `stack test`. With dependencies cached on Linux, run all tests over loopback
in an isolated network namespace:

```sh
unshare -Urn sh -ec 'ip link set lo up; stack --system-ghc --no-install-ghc --lock-file error-on-write test'
```
