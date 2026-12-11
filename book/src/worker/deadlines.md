# Leases and Deadlines

```haskell
config { Worker.visibilityTimeout = 60 }     -- lease length (default)
config { Worker.jobHeartbeatInterval = 30 }  -- lease renewal cadence (default)
config { Worker.maxJobDuration = Just 300 }  -- handler time limit (default: Nothing)
```

A report that calls a slow vendor API gets five minutes, then retries:

```haskell
config <- Worker.transactionalWorkerConfig 4 processReport
let reportConfig = config { Worker.maxJobDuration = Just 300 }
```

`last_error` records the exceeded duration.

> [!IMPORTANT]
> Without `maxJobDuration`, a hung handler holds its job and renews its lease
> for the life of the process.

| Ends the handler | When | Job |
| --- | --- | --- |
| Reclaim | another worker owns the row | `onJobUnavailable`, no retry |
| Lease fence | the lease expires after failed renewals | `onJobUnavailable`, no retry |
| `maxJobDuration` | the handler runs too long | retryable failure |

The lease fence is a local timer. It fires without a database response. After
the database goes away a handler is interrupted one `visibilityTimeout` past
its last renewal. A handler inside `mask` keeps running until it unmasks.

Keep worker and database clocks in sync. A batch whose lease has expired by
the time it reaches its handler fires `onJobClaimed`, then `onJobUnavailable`,
and never runs.

Claim hooks count toward `maxJobDuration` and are interrupted like the handler.

## Startup Checks

The pool refuses to start unless:

- `jobHeartbeatInterval < visibilityTimeout`
- `workerHeartbeatInterval < workerStaleThreshold`
- worker count, batch size, intervals, timeouts and thresholds are positive.
  `gracefulShutdownTimeout` may be zero.
- `retiredCronJobs` names no schedule in `cronJobs`

Timing fields: [`WorkerConfig` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Config.html).
