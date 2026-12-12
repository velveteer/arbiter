# Observability Hooks

```haskell
-- Job duration, DLQ alerts and running time
myHooks = Arb.defaultObservabilityHooks
  { Arb.onJobSuccess = \job startTime endTime ->
      liftIO $ recordHistogram "jobs.duration" (diffUTCTime endTime startTime)
  , Arb.onJobFailedAndMovedToDLQ = \job err ->
      liftIO $ sendAlert (Arb.primaryKey job) err
  , Arb.onJobHeartbeat = \job now startTime ->
      liftIO $ recordGauge "jobs.running_duration" (realToFrac $ diffUTCTime now startTime)
  }

config <- Worker.transactionalWorkerConfig 5 handler
let instrumented = config {Worker.observabilityHooks = myHooks}

-- Add to the hooks already set. Both run even if the first throws.
let instrumented = Worker.withHooks (myHooks <>) config

-- Hooks written in the base monad, for a worker in a transformer
let instrumented = config {Worker.observabilityHooks = Arb.hoistObservabilityHooks lift appHooks}
```

- A throwing hook is logged and ignored.
- A nack, an unsettled job and a job still running at shutdown fire no outcome hook.
- Reaper activity goes to the run's [`onMaintenance`](maintenance.md).

Orville: `orvilleHooks` in [arbiter-orville](../backends/orville.md).
Every hook: [`ObservabilityHooks` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Types.html#t:ObservabilityHooks).
