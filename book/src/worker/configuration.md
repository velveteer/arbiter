# Worker Configuration

```haskell
-- Opens a connection pool sized for the workers, closes it on exit
Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers

-- Keep the env, for example to share it with producers
poolCfg <- Worker.poolConfigForWorkers workers
env <- ArbS.createSimpleEnvWithConfig (Proxy @AppRegistry) connStr "arbiter" poolCfg
ArbS.runSimpleDb env (Worker.runWorkerPools workers)
```

Pass the same pools to [`shutdownWorkerPools`](shutdown.md). For workers in an
application monad, write a `DbBracket` that opens its pool, as
[arbiter-orville](../backends/orville.md) shows.

## Multiple Queues

One config runs alone. Several run as a tuple or a record, one pool per queue:

```haskell
let workers = (emailConfig, imageConfig)
```

A record names each pool. Derive `WorkerPools` with `Generic`:

```haskell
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
```

Each pool serves its payload's queue from the registry. A second pool for a
queue is a type error. Tuples run to seven pools and nest for more.

When one pool exits, the others stop. `runWorkerPoolsIn` then throws the first
failure.

`ARBITER_ENABLED_QUEUES` selects pools by name. Unset, every pool starts. An
unknown name throws at startup.

```bash
ARBITER_ENABLED_QUEUES=email_queue,image_queue
```

## Configuration Types

| Constructor | Transaction | Finalization |
| --- | --- | --- |
| `transactionalWorkerConfig` | wraps the handler | a return acks and stores the result. An exception rolls back, then retries or moves to the DLQ. |
| `manualWorkerConfig` | none | callbacks, one job per call |
| `batchedWorkerConfig` | none | callbacks, up to `batchSize` jobs per call |

A manual or batched handler must ack, fail, or nack each job:

| Handler | Unfinalized job |
| --- | --- |
| returns | redelivered after its lease expires, with the attempt spent |
| throws | handled as the exception directs. See [Error Handling](../features/error-handling.md) |

A nack consumes no attempt. The job is redelivered after its lease expires.

`withDbTransaction` around a callback commits the ack with your writes. See
[Batched Handlers](batched-handlers.md).

Timings: [Leases and Deadlines](deadlines.md). Reaper: [Maintenance](maintenance.md).
Field reference: [`WorkerConfig` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html).
