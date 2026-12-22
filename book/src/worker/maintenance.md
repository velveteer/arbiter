# Maintenance

```haskell
-- Defaults. A run has one reaper, whatever its number of pools.
let maintenance cfg =
      cfg
        { Worker.maintenanceInterval = 300        -- group refresh, sweeps, archive, DLQ and dedup window purges
        , Worker.maintenanceSparseInterval = 3600 -- rate-limit bucket and concurrency key prunes
        , Worker.maintenanceBucketIdle = 300      -- idle age before a full bucket is pruned
        , Worker.maintenanceTimeout = 300         -- statement timeout
        }
Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") $
  Worker.withMaintenance maintenance workers

-- Per pool
config {Worker.workerStaleThreshold = 300} -- heartbeat age before its worker row is swept
```

Each operation runs once per window across every run and replica on the schema.
The shortest window wins.

## Without a Worker Pool

```haskell
-- One pass. A producer-only service calls it on its own timer.
failed <- runDb (Worker.runMaintenancePass Worker.defaultLogConfig Worker.defaultMaintenanceConfig)
```

Or call `POST /arbiter/api/maintenance` from a cron job.

## Removing a Queue

```haskell
-- Dropping a queue from the registry leaves its tables. Retire it.
-- Stop producing to old_email_queue first. Each migrate retries the drop
-- until the queue is empty, unlocked and has no live worker.
migrationConfig = Mig.defaultMigrationConfig {Mig.retiredQueues = ["old_email_queue"]}

-- Find and drop leftovers by hand
orphans <- Mig.orphanedQueues (Proxy @AppRegistry) connStr "arbiter"
for_ orphans $ \queue -> do
  result <- Mig.dropQueue connStr "arbiter" Mig.defaultMigrationConfig queue
  case result of
    Mig.MigrationSuccess -> putStrLn ("dropped " <> show queue)
    Mig.MigrationError why -> putStrLn ("kept " <> show queue <> ": " <> why)

-- Drop a queue that still holds jobs or has workers. Stop them and its producers first.
result <- Mig.forceDropQueue connStr "arbiter" Mig.defaultMigrationConfig "old_email_queue"
```
