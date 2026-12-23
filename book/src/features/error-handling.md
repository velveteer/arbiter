# Error Handling

```haskell
-- workerConfig: the returned outcome settles the job
processCharge job = do
  result <- liftIO $ chargeCard (Arb.payload job)
  pure $ case result of
    -- Retry after the job's backoff. An exception does the same.
    Left Timeout -> Worker.Retry "gateway timeout"
    -- Retry after the gateway's delay
    Left (RateLimited retryAfter) -> Worker.RetryAfter retryAfter "gateway busy"
    -- Straight to the dead-letter queue
    Left (CardDeclined reason) -> Worker.DeadLetter ("declined: " <> reason)
    Right receipt -> Worker.Done receipt

-- transactionalWorkerConfig: throw, with throwRetryable, throwRetryableAfter or throwPermanent
processExport conn job = do
  -- Upstream not ready: try again in a minute without spending an attempt.
  -- For a grouped job, throwRetryableAfter keeps the group's order.
  ready <- liftIO $ upstreamReady (Arb.payload job)
  unless ready (Arb.throwNackAfter 60)
  runExport conn job

-- batchedWorkerConfig: settle each job. A throw fails every job that is not settled.
processImages jobs cbs = for_ jobs $ \job ->
  liftIO (scoreImage (Arb.payload job)) >>= \case
    Left (Corrupt reason) -> Worker.deadLetter cbs job reason
    Left Busy -> Worker.retryAfter cbs job 30 "model busy"
    Right score -> Worker.ackWith cbs job score
```

- A retry on the last attempt goes to the [DLQ](dead-letter-queue.md). So does a payload that fails to decode.
- A job that waits for a retry holds its [group](../architecture.md#group-ordering).
- The wait comes from the job's [backoff](backoff.md).
- To stop a whole job tree, see [Job Trees](job-trees.md).
