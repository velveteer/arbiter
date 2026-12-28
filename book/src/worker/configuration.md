# Worker Configuration

```haskell
-- Database work. The transaction stays open while the handler runs.
emailConfig <- Worker.transactionalWorkerConfig 5 logEmail
-- Slow or external work. No transaction. The returned outcome settles the job.
imageConfig <- Worker.workerConfig 2 processImage
let workers = (emailConfig, imageConfig)

-- Opens a connection pool sized for the workers, closes it on exit
Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) workers

-- Your own env, its pool sized for the workers
poolCfg <- Worker.poolConfigForWorkers workers
env <- ArbS.createSimpleEnvWithConfig AppRegistry connStr poolCfg
ArbS.runSimpleDb env (Worker.runWorkerPools workers)
```

Orville application monad: use `withOrvilleDb`, as [arbiter-orville](../backends/orville.md) shows. For other application monads, write a [`DbBracket`](https://arbiterq.dev/arbiter-worker/Arbiter-Worker.html#t:DbBracket).

## Multiple Queues

```haskell
-- A record holds one pool per queue. A second pool for a queue is a type error.
data Workers = Workers
  { email :: Worker.WorkerConfig App EmailPayload
  , images :: Worker.WorkerConfig App ImagePayload
  }
  deriving stock (Generic)
  deriving (Worker.WorkerPools App) via (Generically Workers)

workers <-
  Workers
    <$> Worker.transactionalWorkerConfig 5 logEmail
    <*> Worker.workerConfig 2 processImage

-- One setting for every pool
let tuned = Worker.mapWorkerPools (\cfg -> cfg {Worker.gracefulShutdownTimeout = Just 60}) workers
```

- When one pool exits, the others stop.

```bash
# Run a subset of pools in this deployment. Unset runs all. An unknown name throws at startup.
ARBITER_ENABLED_QUEUES=email_queue,image_queue
```

## Handler Styles

```haskell
-- One job with no transaction. Return its Outcome.
Worker.workerConfig 5 handler
-- One job in the ack's transaction. Return to ack, throw to retry. A wrapper for
-- Worker.workerConfig 5 (pure . Worker.Commit . handler)
Worker.transactionalWorkerConfig 5 handler
-- Up to 10 jobs at once, settled with callbacks. A size of 1 gives one job per call.
Worker.batchedWorkerConfig 5 10 handler
```

Callbacks: [Batched Handlers](batched-handlers.md). A throwing
handler: [Error Handling](../features/error-handling.md). All fields:
[`WorkerConfig` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html).

## Outcomes

```haskell
Worker.done                      -- ack, on a queue that stores no result
Worker.Done result               -- ack, and store the result
Worker.Commit (saveReceipt r)    -- write and ack in one transaction
Worker.Spawn children            -- run the children, then this job again
Worker.Retry "timeout"           -- retry after the backoff, or dead-letter on the last attempt
Worker.RetryAfter 30 "busy"      -- retry after 30 seconds
Worker.DeadLetter "bad input"    -- straight to the dead-letter queue
Worker.CancelTree "stop"         -- delete the whole job tree
Worker.CancelBranch "stop"       -- delete the parent and its descendants
Worker.ReleaseAfter 60           -- run again in 60 seconds, attempt not spent
```

> [!IMPORTANT]
> `ReleaseAfter` can let later jobs in the [group](../architecture.md#group-ordering) run
> first. Return `RetryAfter` to keep the order.

> [!IMPORTANT]
> The handler's own transactions commit before the ack. For writes that must commit
> with it, return `Commit`.
