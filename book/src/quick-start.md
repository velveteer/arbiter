# Quick Start

The guide uses these import names:

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Core.Admin qualified as Admin
import Arbiter.Hasql qualified as ArbH      -- or your backend
import Arbiter.Migrations qualified as Mig
import Arbiter.Orville qualified as ArbO
import Arbiter.Simple qualified as ArbS
import Arbiter.Worker qualified as Worker
```

## Payload and Result Types

```haskell
{-# LANGUAGE DataKinds, DerivingVia, OverloadedStrings #-}

import Arbiter.Core (QueuePayload (..))
import Data.Aeson (FromJSON, ToJSON)
import Data.Text (Text)
import GHC.Generics (Generic, Generically (..))

data EmailPayload
  = SendWelcome Text Text
  | SendReceipt Text Int
  deriving stock (Eq, Show, Generic)
  deriving (ToJSON, FromJSON) via (Generically EmailPayload)

instance QueuePayload EmailPayload

data ImagePayload
  = ResizeImage Text Int Int
  | GenerateThumbnail Text
  deriving stock (Eq, Show, Generic)
  deriving (ToJSON, FromJSON) via (Generically ImagePayload)

instance QueuePayload ImagePayload

-- A handler result, stored for a parent job or the archive. See Job Results.
data Score = Score
  { sharpness :: Double
  , sizeBytes :: Int
  }
  deriving stock (Eq, Show, Generic)
  deriving (ToJSON, FromJSON) via (Generically Score)
```

Optional `QueuePayload` methods: [kinds](features/kinds.md), [rate limits](features/rate-limiting.md),
[concurrency](features/concurrency-limiting.md) and [cron](features/cron.md). All of them: [`QueuePayload` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-QueuePayload.html).

## Type-Level Registry

```haskell
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, QueueSpec (..))

-- "arbiter" is the PostgreSQL schema.
-- One payload type per queue. A repeated table name or payload type is a type error.
type AppRegistry =
  Registry "arbiter"
    '[ Queue "email_queue" EmailPayload               -- no result
     , QueueWithResult "image_queue" ImagePayload Score
     ]
```

To run the same queues in more than one schema, make the schema a parameter:

```haskell
type AppIn schema = Registry schema '[ Queue "email_queue" EmailPayload ]

ArbS.withSimpleDb (AppIn "arbiter_eu") connStr Arb.defaultPoolConfig $ \runDb -> ...
```

Some functions take the registry or a payload type as an argument:

```haskell
Admin.listDLQJobs EmailPayload 50 0

-- When a constructor has the same name as its type. GHC2021 needs ExplicitNamespaces.
Admin.listDLQJobs (type SyncPayload) 50 0
```

## Migrations

```haskell
import Arbiter.Migrations qualified as Mig
import Data.ByteString (ByteString)

-- Every backend takes a libpq connection string
connStr :: ByteString
connStr = "host=localhost dbname=app"

main :: IO ()
main = do
  -- Throws Mig.MigrationFailed on failure
  Mig.runMigrationsForRegistryOrThrow AppRegistry connStr Mig.defaultMigrationConfig
```

If the app user cannot create schemas, create the schema as an admin first:

```sql
CREATE SCHEMA IF NOT EXISTS arbiter;
GRANT USAGE, CREATE ON SCHEMA arbiter TO your_app_user;
```

- Rerun after an [upgrade](installation.md#upgrading), and after changing the registry, a rate limit or concurrency policy, a cron schedule, `enableNotifications`, `enableEventStreaming` or `rateLimitDurability`.
- Never edit the migration history.
- Replicas can migrate at the same time, except through a transaction-mode pooler. `migrationLockTimeout` bounds the wait.

Removing a queue: [Maintenance](worker/maintenance.md#removing-a-queue).

## Inserting Jobs

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Simple qualified as ArbS
import Control.Monad (void)
import Data.Function ((&))

-- Opens a pool, closes it when the block returns
ArbS.withSimpleDb AppRegistry connStr Arb.defaultPoolConfig $ \runDb -> runDb $ do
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

```haskell
-- Replaced and Skipped need a dedup key
Arb.insertJob job >>= \case
  Arb.Inserted inserted -> ...
  Arb.Replaced replaced -> ...
  Arb.Skipped reason -> ...
```

See [Deduplication](features/deduplication.md).

## Processing Jobs

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Simple qualified as ArbS
import Arbiter.Worker qualified as Worker
import Control.Monad.IO.Class (liftIO)

main :: IO ()
main = do
  -- Five worker threads. The returned outcome settles each job.
  config <- Worker.workerConfig 5 processEmail
  Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) config

type App = ArbS.SimpleDb AppRegistry IO

processEmail :: Worker.OutcomeHandler App EmailPayload
processEmail job = do
  result <- liftIO $ case Arb.payload job of
    SendWelcome recipient name -> sendEmail recipient ("Welcome, " <> name)
    SendReceipt recipient _ -> sendEmail recipient "Your receipt"
  -- A failure retries after backoff, or dead-letters on the last attempt
  pure $ either Worker.Retry Worker.Done result
```

To save something with the ack, return `Commit`:

```haskell
handler job = do
  receipt <- liftIO $ chargeCard (Arb.payload job)
  pure $ Worker.Commit (saveReceipt receipt)

-- withConn is the transaction's connection. A write on another one commits on its own.
saveReceipt :: Receipt -> App ()
saveReceipt receipt = ArbS.withConn $ \conn ->
  void $ liftIO $ PG.execute conn
    "INSERT INTO receipts (charge_id) VALUES (?)"
    (PG.Only (chargeId receipt))
```

For database work, run the whole handler in the ack's transaction:

```haskell
import Control.Monad (void)
import Data.Aeson qualified as Aeson
import Database.PostgreSQL.Simple qualified as PG

config <- Worker.transactionalWorkerConfig 5 logEmail

-- Commits with the ack, or not at all. A throw rolls back, then retries or dead-letters.
logEmail :: Arb.JobRead EmailPayload -> App ()
logEmail job = ArbS.withConn $ \conn ->
  void $ liftIO $ PG.execute conn
    "INSERT INTO email_log (payload) VALUES (?)"
    (PG.Only (Aeson.toJSON (Arb.payload job)))
```

See [Worker Configuration](worker/configuration.md),
[Batched Handlers](worker/batched-handlers.md) and [Testing](worker/testing.md).
