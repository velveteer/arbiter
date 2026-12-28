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

The limit does not interrupt a commit in progress. The worker waits up to 30 seconds for the
commit, then reports the job by its result. After 30 seconds without an answer, the job may
have completed, and the worker retries it if its row is still there. The Orville backend
waits without a limit.

If the connection failed before the commit reached the server, the server keeps the job's row
locked until it ends that session. The retry waits for the lock. To limit this wait, set
`idle_in_transaction_session_timeout` or the TCP keepalive settings on the server.
