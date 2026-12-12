# Maintenance

```haskell
-- Defaults
config {Worker.reaperInterval = 300}        -- group refresh, sweeps, archive and DLQ purges
config {Worker.reaperSparseInterval = 3600} -- rate-limit bucket and concurrency key prunes
config {Worker.reaperBucketIdle = 300}      -- idle age before a full bucket is pruned
config {Worker.reaperTimeout = 300}         -- statement timeout
config {Worker.workerStaleThreshold = 300}  -- heartbeat age before a worker row is swept
```

Each operation runs once per window across every pool and replica on the schema.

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
