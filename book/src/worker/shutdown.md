# Graceful Shutdown

```haskell
import System.Posix.Signals qualified as Signals

-- Drain on SIGTERM and SIGINT. Pass the same pools to both calls
let workers = (emailConfig, imageConfig)
    shutdown = Signals.Catch $ Worker.shutdownWorkerPools workers
void $ Signals.installHandler Signals.sigTERM shutdown Nothing
void $ Signals.installHandler Signals.sigINT shutdown Nothing

Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers
```

- Claiming stops at once. `runWorkerPoolsIn` returns when in-flight jobs finish
  or after `gracefulShutdownTimeout` (default `Just 30`, `Nothing` waits indefinitely).
- A job still running at the timeout is redelivered after its lease expires.
- If a worker thread or the reaper dies, every pool drains and `runWorkerPoolsIn`
  throws `WorkerPoolCrashed`.
