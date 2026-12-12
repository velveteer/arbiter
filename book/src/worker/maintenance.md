# Maintenance

```haskell
-- Defaults. A run has one reaper, whatever its number of pools.
let maintenance cfg =
      cfg
        { Worker.maintenanceInterval = 300        -- group refresh, sweeps, archive and DLQ purges
        , Worker.maintenanceSparseInterval = 3600 -- rate-limit bucket and concurrency key prunes
        , Worker.maintenanceBucketIdle = 300      -- idle age before a full bucket is pruned
        , Worker.maintenanceTimeout = 300         -- statement timeout
        }
Worker.runWorkerPools (Worker.withMaintenance maintenance workers)

-- Per pool
config {Worker.workerStaleThreshold = 300} -- heartbeat age before its worker row is swept
```

Each operation runs once per window across every run and replica on the schema.
The shortest window wins. `Worker.onMaintenance` reports the rows each operation
touched. `Otel.runWorkerPools` records them as metrics.

## Without a Worker Pool

```haskell
-- One pass. A producer-only service calls it on its own timer.
let pace =
      Worker.MaintenancePace
        { Worker.paceWindow = 300
        , Worker.paceSparseWindow = Worker.defaultMaintenanceSparseInterval
        , Worker.paceBucketIdle = Worker.defaultMaintenanceBucketIdle
        }
failed <-
  runDb $
    Worker.runMaintenancePass Worker.defaultLogConfig (\_ _ -> pure ()) pace Worker.defaultMaintenanceTimeout
```

Or call `POST /api/maintenance` from a cron job.

## Removing a Queue

Dropping a queue from the registry leaves its tables. Retire it:

```haskell
-- Stop producing to old_email_queue first. Each migrate retries the drop
-- until the queue is empty, unlocked and has no live worker.
config = Mig.defaultMigrationConfig {Mig.retiredQueues = ["old_email_queue"]}
```

Find and drop leftovers by hand:

```haskell
orphans <- Mig.orphanedQueues (Proxy @AppRegistry) connStr "arbiter"
for_ orphans $ \queue -> do
  result <- Mig.dropQueue connStr "arbiter" Mig.defaultMigrationConfig queue
  case result of
    Mig.MigrationSuccess -> putStrLn ("dropped " <> show queue)
    Mig.MigrationError why -> putStrLn ("kept " <> show queue <> ": " <> why)
```

`forceDropQueue` drops a queue that still holds jobs or has workers. Stop its
workers and producers first.
