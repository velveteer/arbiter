# Quick Start

## Payload and Result Types

```haskell
data EmailPayload
  = SendWelcome Text Text
  | SendReceipt Text Int
  deriving stock (Eq, Show, Generic)
  deriving anyclass (ToJSON, FromJSON)

data ImagePayload
  = ResizeImage Text Int Int
  | GenerateThumbnail Text
  deriving stock (Eq, Show, Generic)
  deriving anyclass (ToJSON, FromJSON)

-- A handler result, stored for a parent rollup or the archive
data Score = Score
  { sharpness :: Double
  , sizeBytes :: Int
  }
  deriving stock (Eq, Show, Generic)
  deriving anyclass (ToJSON, FromJSON)
```

See [Job Results](features/results.md).

## Type-Level Registry

```haskell
import Arbiter.Core.QueueRegistry (Queue, QueueSpec (..))

-- One payload type per queue. A repeated table name or payload type is a type error.
type AppRegistry =
  '[ Queue "email_queue" EmailPayload               -- no result
   , QueueWithResult "image_queue" ImagePayload Score
   ]
```

## Migrations

```haskell
import Arbiter.Migrations qualified as Mig
import Data.Proxy (Proxy (..))
import System.Exit (die)

main :: IO ()
main = do
  result <- Mig.runMigrationsForRegistry (Proxy @AppRegistry) connStr "arbiter" Mig.defaultMigrationConfig
  case result of
    Mig.MigrationSuccess -> putStrLn "Migrations complete"
    Mig.MigrationError err -> die $ "Migration failed: " <> err
```

If the app user cannot create schemas, create the schema as an admin first:

```sql
CREATE SCHEMA IF NOT EXISTS arbiter;
GRANT USAGE, CREATE ON SCHEMA arbiter TO your_app_user;
```

- Rerun after changing `enableNotifications`, `enableEventStreaming` or `rateLimitDurability`.
- Never edit the migration history.
- Replicas can migrate at the same time, except through a transaction-mode pooler. `migrationLockTimeout` bounds the wait.

### Removing a Queue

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

## Inserting Jobs

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Simple qualified as ArbS
import Control.Monad (void)
import Data.Function ((&))
import Data.Proxy (Proxy (..))

-- Opens a pool, closes it when the block returns
ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter" Arb.defaultPoolConfig $ \runDb -> runDb $ do
  -- Ungrouped: any free worker runs it
  _ <- Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

  -- Grouped: jobs with the same key run one at a time, in order
  _ <- Arb.insertJob (Arb.defaultGroupedJob "user-42" $ SendReceipt "alice@example.com" 1001)

  -- Configure with setters
  _ <- Arb.insertJob $
    Arb.defaultJob (SendWelcome "bob@example.com" "Bob")
      & Arb.setPriority 10
      & Arb.setMaxAttempts (Just 3)
      & Arb.setArchiveFor (Just Arb.dayRetention)

  -- Both or neither. Nested calls are savepoints.
  Arb.withDbTransaction $ do
    _ <- Arb.insertJob (Arb.defaultJob $ SendWelcome "carol@example.com" "Carol")
    void $ Arb.insertJob (Arb.defaultJob $ SendReceipt "carol@example.com" 1002)
```

Enqueue in your own transaction: [arbiter-simple](backends/simple.md),
[arbiter-hasql](backends/hasql.md), [arbiter-orville](backends/orville.md).

`insertJob` returns `Nothing` when a [dedup key](features/deduplication.md)
skips the insert.

## Processing Jobs

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Simple qualified as ArbS
import Arbiter.Worker qualified as Worker
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.Proxy (Proxy (..))
import Database.PostgreSQL.Simple qualified as PG

main :: IO ()
main = do
  -- Five worker threads. Each job runs in a transaction with its ack.
  config <- Worker.transactionalWorkerConfig 5 processEmail
  Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") config

processEmail :: Arb.JobHandler (ArbS.SimpleDb AppRegistry IO) EmailPayload ()
processEmail conn job =
  case Arb.payload job of
    SendWelcome recipient name -> do
      result <- liftIO $ sendEmail recipient ("Welcome, " <> name)
      -- An exception rolls back, then retries or dead-letters
      either Arb.throwRetryable pure result

    SendReceipt recipient orderId ->
      -- Commits with the ack, or not at all
      void $ liftIO $ PG.execute conn
        "INSERT INTO email_log (recipient, order_id) VALUES (?, ?)"
        (recipient, orderId)
```

Without a worker transaction, ack through callbacks:

```haskell
config <- Worker.manualWorkerConfig 5 processEmail

processEmail
    :: Arb.JobRead EmailPayload
    -> Worker.BatchCallbacks (ArbS.SimpleDb AppRegistry IO) EmailPayload ()
    -> ArbS.SimpleDb AppRegistry IO ()
processEmail job cbs = do
  liftIO $ deliverEmail (Arb.payload job)
  Worker.ack cbs job
```

See [Worker Configuration](worker/configuration.md) and
[Batched Handlers](worker/batched-handlers.md).
