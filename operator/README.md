# Single-job Batch verification

The Python driver uses SQLite for durable intent and receipts. Its Haskell transport links to the exact libraries built from the #126 archives. Use a private directory on a persistent filesystem. Keep one journal for the entire approval, including after any interruption.

Verify the archive checksums from #4. Build with `operator/build QUALIFIED_CABAL_PROJECT PRIVATE_OUTPUT` under GHC 9.10.3. Rehearse with `python3 operator/rehearse.py PRIVATE_OUTPUT/transport` in a network namespace with only loopback enabled.

After the #4 preflight passes, provide the project credential through OPENAI_API_KEY and invoke `python3 operator/run.py PRIVATE_JOURNAL PRIVATE_OUTPUT/transport`. A pending job exits 75. Invoke the same command hourly until terminal or the 26-hour limit. Other failures require examining the private journal. Keep the original journal after completion. A missing reply for a debited action needs private reconciliation before any further operator action. Archive only redacted results on GitHub.

The input limit is a pre-upload operator check on the fixed prompt and provider framing. The post-run usage check validates observed billing units. The provider price and account conditions are also checked separately before upload.
