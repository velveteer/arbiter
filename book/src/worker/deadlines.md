# Leases and Deadlines

```haskell
import System.Timeout (timeout)

-- A slow external call, with no transaction held open. Each job gets its own bound.
config <- Worker.workerConfig 4 $ \job -> do
  done <- liftIO (timeout (microsFor (Arb.payload job)) (callVendor (Arb.payload job)))
  pure $ maybe (Worker.Retry "vendor timeout") Worker.Done done

-- The pool's ceiling, above the longest per-job bound
let vendorConfig = config {Worker.maxJobDuration = Just 600}

-- Defaults
config {Worker.visibilityTimeout = 60}     -- lease length
config {Worker.jobHeartbeatInterval = 30}  -- lease renewal, below visibilityTimeout
config {Worker.maxJobDuration = Nothing}   -- no handler time limit
```

> [!IMPORTANT]
> Without `maxJobDuration`, a hung handler holds its job and renews its lease
> for the life of the process.

## A Commit with No Answer

```haskell
-- If the network fails during a commit, the server can keep the job's row locked. The retry
-- waits for it. End a dead session after 5 minutes. Set it above the longest time that a
-- transactional handler spends between statements.
connStr = "host=db dbname=app options='-c idle_in_transaction_session_timeout=300000'"
```

| After the commit is sent | Result |
| --- | --- |
| `maxJobDuration` ends | the commit finishes first |
| the commit answers within 30 seconds | the job is reported by its result |
| no answer in 30 seconds | the job is retried if its row is still there |
| no answer, on Orville | the worker waits without a limit |
