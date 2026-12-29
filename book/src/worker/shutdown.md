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

```haskell
-- Wait up to 2 minutes for in-flight jobs. The default is 30 seconds, and Nothing waits
-- until they finish. The Kubernetes grace period must be longer.
config {Worker.gracefulShutdownTimeout = Just 120}

-- arbiter-orville, and arbiter-hasql with pqi-ffi, cannot cancel a running statement.
-- Limit it on the server, or the shutdown waits for it. Migrations need a string without it.
workerConnStr = "host=db dbname=app options='-c statement_timeout=60000'"
```

- Claiming stops at once. `runWorkerPoolsIn` returns when the jobs finish or the timeout ends.
- A job still running at the timeout is redelivered after its lease expires, with the
  attempt spent.
- If a worker thread or the maintenance thread dies, every pool drains and `runWorkerPoolsIn`
  throws `WorkerPoolCrashed`.
- If an async that a handler linked fails, only that job fails. End the async with the
  handler, as `withAsync` does. A later failure can hit the next job on the thread.
