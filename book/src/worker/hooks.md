# Observability Hooks

```haskell
-- Job duration, handler dead-letter alerts and running time
myHooks = Arb.defaultObservabilityHooks
  { Arb.onJobSuccess = \_job event ->
      liftIO $ recordHistogram "jobs.duration" (diffUTCTime (Arb.successFinishedAt event) (Arb.successStartedAt event))
  , Arb.onJobFailedAndMovedToDLQ = \job event ->
      liftIO $ sendAlert (Arb.primaryKey job) (Arb.deadLetterError event)
  , Arb.onJobHeartbeat = \_job event ->
      liftIO $ recordGauge "jobs.running_duration" $
        realToFrac (diffUTCTime (Arb.heartbeatExtendedAt event) (Arb.heartbeatStartedAt event))
  }

config <- Worker.transactionalWorkerConfig 5 handler
let instrumented = config {Worker.observabilityHooks = myHooks}

-- Add to the hooks already set. Both run even if the first throws.
let instrumented = Worker.withHooks (myHooks <>) config

-- Hooks written in the base monad, for a worker in a transformer
let instrumented = config {Worker.observabilityHooks = Arb.hoistObservabilityHooks lift appHooks}
```

- Each hook takes the job and its own event record.
- A throwing hook is logged and ignored.
- `onJobFailedAndMovedToDLQ` fires only after a handler failure. A payload that fails to
  decode and a job that [maintenance](maintenance.md) dead-letters fire no hook. To alert on
  every DLQ entry, watch the [DLQ depth metric](../opentelemetry.md#metrics) or
  `Admin.countDLQJobs`.
- A released job, an unsettled job and a job still running at shutdown fire no outcome hook.

Orville: `orvilleHooks` in [arbiter-orville](../backends/orville.md).
Every hook: [`ObservabilityHooks` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Types.html#t:ObservabilityHooks).
