# Leases and Deadlines

```haskell
import System.Timeout (timeout)

-- A slow external call, with no transaction held open. Each job gets its own bound.
config <- Worker.manualWorkerConfig 4 $ \job cbs -> do
  done <- liftIO (timeout (microsFor (Arb.payload job)) (callVendor (Arb.payload job)))
  maybe (Worker.failRetry cbs job "vendor timeout") (\_ -> Worker.ack cbs job) done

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
