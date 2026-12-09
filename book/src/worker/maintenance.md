# Maintenance

Each worker pool runs a reaper. Every `reaperInterval` it runs a maintenance
pass over every queue in the schema.

| Operation | Every | Work |
| --- | --- | --- |
| `RefreshGroups` | `reaperInterval` | recompute group summaries |
| `SweepStaleWorkers` | `reaperInterval` | delete workers with a stale heartbeat |
| `SweepExhaustedJobs` | `reaperInterval` | move exhausted jobs to the DLQ |
| `SweepCancelledJobs` | `reaperInterval` | delete force-cancelled jobs whose lease lapsed |
| `ReconcileConcurrencyStale` | `reaperInterval` | rebuild concurrency counts after a crash |
| `PurgeArchives` | `reaperInterval` | delete expired archived jobs |
| `PurgeDLQ` | `reaperInterval` | delete expired DLQ jobs |
| `PruneRateLimitBuckets` | `reaperSparseInterval` | delete idle rate-limit buckets |
| `ReconcilePruneConcurrency` | `reaperSparseInterval` | recount concurrency keys and delete unused ones |

The rate-limit and concurrency operations run only when the pool's registry
declares that kind of policy.

Each operation runs once per window across every pool and replica sharing the
schema. A row in `arbiter_gates` decides which caller runs it.

## Settings

| `WorkerConfig` field | Meaning | Default |
| --- | --- | --- |
| `reaperInterval` | time between passes | `300` |
| `reaperSparseInterval` | window for the bucket and concurrency prunes | `3600` |
| `reaperBucketIdle` | idle age before a rate-limit bucket is pruned | `300` |
| `reaperTimeout` | statement timeout for maintenance | `300` |
| `workerStaleThreshold` | heartbeat age before a worker row is swept | `300` |

`onMaintenance` receives each operation and its row count. See
[Hooks](hooks.md).

## Without a Worker Pool

`runMaintenancePass` runs one pass. Call it on a timer:

```haskell
let pace =
      Worker.MaintenancePace
        { Worker.paceWindow = 300
        , Worker.paceSparseWindow = Worker.defaultMaintenanceSparseInterval
        , Worker.paceBucketIdle = Worker.defaultMaintenanceBucketIdle
        }
failed <-
  ArbS.runSimpleDb env $
    Worker.runMaintenancePass Worker.defaultLogConfig (\_ _ -> pure ()) pace Worker.defaultMaintenanceTimeout
```

The REST API runs the same pass at `POST maintenance`.
