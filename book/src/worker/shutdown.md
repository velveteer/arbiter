# Graceful Shutdown

```haskell
import System.Posix.Signals qualified as Signals

-- Drain on SIGTERM and SIGINT. Pass the same pools to both calls
let workers = (emailConfig, imageConfig)
    shutdown = Signals.Catch $ Worker.shutdownWorkerPools workers
void $ Signals.installHandler Signals.sigTERM shutdown Nothing
void $ Signals.installHandler Signals.sigINT shutdown Nothing

Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) workers
```

- Claiming stops at once. `runWorkerPoolsIn` returns when in-flight jobs finish
  or after `gracefulShutdownTimeout` (default `Just 30`, `Nothing` waits indefinitely).
- `arbiter-orville`, and `arbiter-hasql` with `pqi-ffi`, cannot cancel a running SQL statement.
  The return also waits for it. Set the PostgreSQL `statement_timeout` to limit the wait.
- A job still running at the timeout is redelivered after its lease expires. The stopped
  run uses an attempt.
- If a worker thread or the reaper dies, every pool drains and `runWorkerPoolsIn`
  throws `WorkerPoolCrashed`.
