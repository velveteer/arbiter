# Maintenance

```haskell
-- Defaults. Each runWorkerPools call runs one maintenance thread for all its pools.
let maintenance cfg =
      cfg
        { Worker.maintenanceInterval = 300        -- group refresh, sweeps, concurrency count repair, purges
        , Worker.maintenanceSparseInterval = 3600 -- rate-limit bucket and concurrency key prunes
        , Worker.maintenanceBucketIdle = 300      -- idle age before a full bucket with no jobs is pruned
        , Worker.maintenanceTimeout = 300         -- statement timeout
        }
Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) $
  Worker.withMaintenance maintenance workers

-- Per pool
config {Worker.workerStaleThreshold = 300} -- heartbeat age before its row is swept, unless paused
```

Each operation runs once per window across every run and replica on the schema.
The shortest window wins.

## Without a Worker Pool

```haskell
-- One pass. A producer-only service calls it on its own timer.
failed <- runDb (Worker.runMaintenancePass Worker.defaultLogConfig Worker.defaultMaintenanceConfig)
```

Or call the [REST API](../rest-api.md#maintenance) from cron.

## Removing a Queue

```haskell
-- Dropping a queue from the registry leaves its tables. Retire it.
-- Stop producing to old_email_queue first. Each migrate retries the drop
-- until the queue is empty, unlocked and has no live worker.
migrationConfig = Mig.defaultMigrationConfig {Mig.retiredQueues = ["old_email_queue"]}

-- Find and drop leftovers by hand
orphans <- Mig.orphanedQueues AppRegistry connStr
for_ orphans $ \queue -> do
  result <- Mig.dropQueue AppRegistry connStr Mig.defaultMigrationConfig queue
  case result of
    Mig.MigrationSuccess -> putStrLn ("dropped " <> show queue)
    Mig.MigrationError why -> putStrLn ("kept " <> show queue <> ": " <> why)

-- Drop a queue that still holds jobs or has workers. Stop them and its producers first.
result <- Mig.forceDropQueue AppRegistry connStr Mig.defaultMigrationConfig "old_email_queue"
```
