# Error Handling

```haskell
-- No transaction held across the external call. A throw settles the job.
processCharge job cbs = do
  result <- liftIO $ chargeCard (Arb.payload job)
  case result of
    -- Retry after the pool's backoff. Any other exception does the same.
    Left Timeout -> Arb.throwRetryable "gateway timeout"
    -- Retry after the gateway's delay
    Left (RateLimited retryAfter) -> Arb.throwRetryableAfter retryAfter "gateway busy"
    -- Straight to the dead-letter queue
    Left (CardDeclined reason) -> Arb.throwPermanent ("declined: " <> reason)
    Right receipt -> Worker.ackWith cbs job receipt

processExport conn job = do
  -- Upstream not ready: try again in a minute without spending an attempt
  ready <- liftIO $ upstreamReady (Arb.payload job)
  unless ready (Arb.throwNackAfter 60)
  runExport conn job
```

- A retry on the last attempt goes to the [DLQ](dead-letter-queue.md). So does a payload that fails to decode.
- `throwRetryableAfter` holds the job's [group](../architecture.md#group-ordering) until it runs.
- To stop a whole job tree, see [Job Trees](job-trees.md). Batched handlers use the matching `BatchCallbacks` ([Batched Handlers](../worker/batched-handlers.md)).
