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

## Rehearse one capped Batch job offline

The loopback suite includes the #6 candidate rehearsal. It submits one
synthetic `/v1/responses` JSONL row with storage disabled and no tools.
The test records the custom ID, correlation marker, request ceiling and
deadline before upload. It records the uploaded file and the returned job ID
before restarting with a fresh client. A create with an uncertain result
leaves the receipt unresolved. A restart needs the recorded job ID and verifies
the job, input file, endpoint and correlation marker before trusting any
result files.

The rehearsal caps the entire sequence at 12 requests and debits each
attempt before sending it. It polls with the injected clock and explicit
`retrieveBatch` calls, limits every request to the remaining time, and
discards replies that arrive at or after the deadline. An unknown state,
timeout or rate limit stops polling.
Once a terminal job is confirmed, it fetches each distinct result file once.
Success requires a completed job and a unique matching custom ID with a
completed nested response. A cancelled job can still have partial results.

The separate test-only DELETE operation uses the loopback peer and the
confirmed job's input, output and error IDs. It deduplicates these IDs and
requires the file discriminator, matching ID and `deleted: true`. A missing
or mismatched response remains unresolved in the rehearsal outcome. The
input fixture uses a 48-hour lifetime measured from file creation. The
24-hour Batch completion window uses its own clock. [Batch guide](https://developers.openai.com/api/docs/guides/batch) · [File expiry](https://developers.openai.com/api/reference/resources/files/methods/create) · [File deletion](https://developers.openai.com/api/reference/resources/files/methods/delete)

For hosted verification, the operator still needs a reviewed driver and
separately approved request limits. Treat uncertain submission or cleanup as
an unresolved operation in that handoff. Re-run the suite from the selected
source archives before approving the hosted run.

## Verify the source archive

Batch Client 0.2.0.0 expects both API packages in the 0.2 series. Stack pins
[Batch API](https://github.com/black-belt-badger/openai-batch-api/tree/7e29e8c6c2d16728a577c387000bae550e3a2c48)
and [Responses API](https://github.com/black-belt-badger/openai-responses-api/tree/cd2193565f5e5a65803978e956c91f1580c418f4)
and enables warnings as errors. A normal Cabal build uses `-Wall`; pass
`-fstrict` to enable `-Werror`.

Use GHC 9.10.3, a cached Cabal index and cached third-party dependencies. In
the checkout, run `cabal check` and `cabal sdist --output-directory "$release_dir"`
with `release_dir` set to a fresh absolute directory outside the checkout.
Unpack the client archive there and copy the two accepted API tarballs into the
same directory. Check their SHA-256 values before building.

```text
a3c8390412b59e7ac2e1180cce94df2efe33482edcba2e9cc04a245c9b73cdf4  openai-batch-api-0.2.0.0.tar.gz
504f287e4489fd6388d0e899a7b739d4b7a7ba16611be72691e82970652a0e52  openai-responses-api-0.2.0.0.tar.gz
```

Create `cabal.project` in the release directory with these package inputs.

```cabal
packages: openai-batch-client-0.2.0.0/
          openai-batch-api-0.2.0.0.tar.gz
          openai-responses-api-0.2.0.0.tar.gz
```

With access to the package index, stage any missing third-party tarballs
using `cabal build --only-download openai-batch-client:test:loopback`. Then
run the following from the release directory in a network namespace with only
loopback enabled. The loopback suite checks
the Files adapter, pagination, deadlines, cancellation, submission without
replay and malformed JSONL. The archive includes the MIT license, README,
public modules and self-contained test sources.

```sh
unshare -Urn env -u OPENAI_API_KEY -u OPENAI_RUN_LIVE sh -ec '
  ip link set lo up
  cabal build openai-batch-client:lib:openai-batch-client
  cabal test openai-batch-client:test:loopback --test-show-details=direct
  cabal haddock openai-batch-client:lib:openai-batch-client
'
```
