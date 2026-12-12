# Maintenance

```haskell
-- Reap every minute and count the rows each operation touched
let report op rows = liftIO $ recordCounter "arbiter_maintenance_rows" (Worker.maintenanceOpName op) rows
    reaping = Worker.withMaintenance report (config {Worker.reaperInterval = 60})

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
-- A producer-only service runs the pass on its own timer
maintenance :: (forall a. ArbS.SimpleDb AppRegistry IO a -> IO a) -> IO ()
maintenance runDb = forever $ do
  failed <-
    runDb $
      Worker.runMaintenancePass Worker.defaultLogConfig report pace Worker.defaultMaintenanceTimeout
  unless (null failed) $ alert ("maintenance failed: " <> show failed)
  threadDelay (300 * 1000000)
  where
    pace =
      Worker.MaintenancePace
        { Worker.paceWindow = 300
        , Worker.paceSparseWindow = Worker.defaultMaintenanceSparseInterval
        , Worker.paceBucketIdle = Worker.defaultMaintenanceBucketIdle
        }
    report op rows = liftIO $ recordCounter "arbiter_maintenance_rows" (Worker.maintenanceOpName op) rows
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
