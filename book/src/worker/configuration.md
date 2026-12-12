# Worker Configuration

```haskell
emailConfig <- Worker.transactionalWorkerConfig 5 processEmail
imageConfig <- Worker.manualWorkerConfig 2 processImage
let workers = (emailConfig, imageConfig)

-- Opens a connection pool sized for the workers, closes it on exit
Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers

-- Run producers on the same pool, with room for them
poolCfg <- Worker.poolConfigForWorkers workers
let shared = poolCfg {Arb.poolSize = Arb.poolSize poolCfg + producerConnections}
ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter" shared $ \runDb ->
  race_ (runDb (Worker.runWorkerPools workers)) (runProducers runDb)
```

Application monad: write a `DbBracket`, as [arbiter-orville](../backends/orville.md) shows.

## Multiple Queues

```haskell
-- A record holds one pool per queue. A second pool for a queue is a type error.
data Workers = Workers
  { email :: Worker.WorkerConfig App EmailPayload
  , images :: Worker.WorkerConfig App ImagePayload
  }
  deriving stock (Generic)
  deriving anyclass (Worker.WorkerPools App)

workers <-
  Workers
    <$> Worker.transactionalWorkerConfig 5 processEmail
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
-- One job in a transaction. Return to ack, throw to retry.
Worker.transactionalWorkerConfig 5 handler
-- One job, settled with callbacks
Worker.manualWorkerConfig 5 handler
-- Up to 10 jobs at once, settled with callbacks
Worker.batchedWorkerConfig 5 10 handler
```

Callbacks: [Batched Handlers](batched-handlers.md). A throwing
handler: [Error Handling](../features/error-handling.md). All fields:
[`WorkerConfig` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html).
