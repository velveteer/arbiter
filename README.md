<div align="center">

<h1>
<img src="./arbiter.png" width="120" height="120" alt="" /><br />
Arbiter
</h1>

A PostgreSQL job queue for Haskell applications.

<a href="https://demo.arbiterq.dev/"><img src="https://img.shields.io/badge/Live_Demo-0e7490?style=for-the-badge&amp;logo=rocket&amp;logoColor=white" alt="Live Demo" /></a>
<a href="https://arbiterq.dev/docs/"><img src="https://img.shields.io/badge/Guide-0f766e?style=for-the-badge&amp;logo=readthedocs&amp;logoColor=white" alt="Guide" /></a>
<a href="https://arbiterq.dev/packages.html"><img src="https://img.shields.io/badge/API_Docs-5e5086?style=for-the-badge&amp;logo=haskell&amp;logoColor=white" alt="API Docs" /></a>
<a href="https://github.com/velveteer/arbiter/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/velveteer/arbiter/ci.yml?branch=main&amp;style=for-the-badge&amp;label=CI" alt="CI" /></a>

</div>

## Installation

Arbiter needs GHC 9.10 or later and PostgreSQL 13 or later. GHC 9.14 also needs the
`allow-newer` lines in the [installation guide](https://arbiterq.dev/docs/installation.html).

Add the repository to your project. Replace `arbiter-simple` with
`arbiter-orville` or `arbiter-hasql` in the lists below to use that backend.
Orville keeps `arbiter-libpq` for the listener. Hasql drops `arbiter-libpq` and
needs `pqi-ffi` or `pqi-native`.

**Cabal** - add to your `cabal.project`:

```
source-repository-package
  type: git
  location: https://github.com/velveteer/arbiter.git
  tag: <commit-sha>
  subdir:
    arbiter-core
    arbiter-worker
    arbiter-simple
    arbiter-libpq
    arbiter-migrations
```

**Stack** - add to your `stack.yaml`:

```yaml
extra-deps:
  - git: https://github.com/velveteer/arbiter.git
    commit: <commit-sha>
    subdirs:
      - arbiter-core
      - arbiter-worker
      - arbiter-simple
      - arbiter-libpq
      - arbiter-migrations
```

## Quick Start

**Shared** - the payload and the registry, imported by both sides:

```haskell
{-# LANGUAGE DataKinds, DerivingVia, OverloadedStrings #-}

import Arbiter.Core (QueuePayload (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Data.Aeson (FromJSON, ToJSON)
import Data.Text (Text)
import GHC.Generics (Generic, Generically (..))

data EmailPayload = SendWelcome Text Text
  deriving stock (Eq, Show, Generic)
  deriving (ToJSON, FromJSON) via (Generically EmailPayload)

-- Rate limits, concurrency caps, kinds and cron schedules are optional methods
instance QueuePayload EmailPayload

-- The schema and its queues. Each queue table maps to one payload type, checked at compile time.
type AppRegistry = Registry "arbiter" '[ Queue "email_queue" EmailPayload ]
```

**Migrations** - once per deploy, before either process starts:

```haskell
import Arbiter.Migrations qualified as Mig

-- Throws Mig.MigrationFailed on failure
Mig.runMigrationsForRegistryOrThrow AppRegistry connStr Mig.defaultMigrationConfig
```

**Producer** - enqueues only, no worker configuration:

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Simple qualified as ArbS
import Control.Monad (void)

ArbS.withSimpleDb AppRegistry connStr Arb.defaultPoolConfig $ \runDb ->
  runDb $ void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")
```

**Worker** - a separate process:

```haskell
import Arbiter.Worker qualified as Worker
import Control.Monad.IO.Class (liftIO)

main :: IO ()
main = do
  -- One pool of five worker threads. The returned outcome settles each job.
  config <- Worker.workerConfig 5 processEmail
  Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) config

type App = ArbS.SimpleDb AppRegistry IO

processEmail :: Worker.OutcomeHandler App EmailPayload
processEmail job = case Arb.payload job of
  SendWelcome recipient name -> do
    liftIO $ sendEmail recipient ("Welcome, " <> name)
    pure Worker.done
```

## Transactions

A job can share a transaction with your own writes, both when you enqueue it and when it
completes:

```haskell
import Database.PostgreSQL.Simple qualified as PG

-- The user and the job commit together
signUp :: PG.Connection -> Text -> Text -> IO ()
signUp conn email name = PG.withTransaction conn $ do
  _ <- PG.execute conn "INSERT INTO users (email) VALUES (?)" (PG.Only email)
  ArbS.inTransaction AppRegistry conn $
    void $ Arb.insertJob (Arb.defaultJob $ SendWelcome email name)

-- Commit runs recordWelcome in the transaction that completes the job
processEmail :: Worker.OutcomeHandler App EmailPayload
processEmail job = case Arb.payload job of
  SendWelcome recipient name -> do
    liftIO $ sendEmail recipient ("Welcome, " <> name)
    pure $ Worker.Commit (recordWelcome recipient)

-- withConn gives that transaction's connection
recordWelcome :: Text -> App ()
recordWelcome recipient = ArbS.withConn $ \conn ->
  void $ liftIO $
    PG.execute conn "INSERT INTO welcomed (email) VALUES (?)" (PG.Only recipient)
```

## Limits and Schedules

A payload type declares its own rate limits, concurrency limits and cron
schedules. These are seeded and kept up-to-date by the registry migration.

```haskell
import Arbiter.Concurrency
import Arbiter.Core
import Arbiter.RateLimit

data SyncPayload
  = SyncStore Text
  | SyncAll
  deriving stock (Generic)
  deriving (ToJSON, FromJSON) via (Generically SyncPayload)

instance QueuePayload SyncPayload where
  -- 100 jobs per second, burst 100, shared by all workers
  rateLimitFor = globalLimit (tokenBucket "vendor" 100 1) "api"
  -- 2 syncs at a time for each store
  concurrencyFor = concurrencyBy (concurrencyPolicy "store-sync" 2) store
    where
      store (SyncStore key) = key
      store SyncAll = "all"
  -- A bad cron expression does not compile
  cronSchedules = [schedule "nightly" "0 3 * * *" (\_ -> defaultJob SyncAll)]
```
