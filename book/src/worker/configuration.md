# Worker Configuration

```haskell
-- Database work. The transaction stays open while the handler runs.
emailConfig <- Worker.transactionalWorkerConfig 5 logEmail
-- Slow or external work. No transaction. Ack when done.
imageConfig <- Worker.manualWorkerConfig 2 processImage
let workers = (emailConfig, imageConfig)

-- Opens a connection pool sized for the workers, closes it on exit
Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers

-- Your own env, its pool sized for the workers
poolCfg <- Worker.poolConfigForWorkers workers
env <- ArbS.createSimpleEnvWithConfig (Proxy @AppRegistry) connStr "arbiter" poolCfg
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
    <*> Worker.manualWorkerConfig 2 processImage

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
-- One job in a transaction the handler shares. Return to ack, throw to retry.
Worker.transactionalWorkerConfig 5 handler
-- One job, settled with callbacks
Worker.manualWorkerConfig 5 handler
-- Up to 10 jobs at once, settled with callbacks
Worker.batchedWorkerConfig 5 10 handler
```

Callbacks: [Batched Handlers](batched-handlers.md). A throwing
handler: [Error Handling](../features/error-handling.md). All fields:
[`WorkerConfig` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html).
