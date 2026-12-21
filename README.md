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
import Arbiter.Core (Defaults (..), HasConcurrency, HasCron, HasKind, HasRateLimit)
import Arbiter.Core.QueueRegistry (Queue)
import GHC.Generics (Generic, Generically (..))

-- Each payload derives the feature classes it does not use through Defaults (DerivingVia)
data EmailPayload = SendWelcome Text Text
  deriving stock (Eq, Show, Generic)
  deriving (ToJSON, FromJSON) via (Generically EmailPayload)
  deriving (HasKind, HasRateLimit, HasConcurrency, HasCron) via (Defaults EmailPayload)

-- Each queue table maps to one payload type, checked at compile time.
type AppRegistry = '[ Queue "email_queue" EmailPayload ]
```

**Migrations** - once per deploy, before either process starts:

```haskell
import Arbiter.Migrations qualified as Mig
import Data.Proxy (Proxy (..))

-- Throws Mig.MigrationFailed on failure
Mig.runMigrationsForRegistryOrThrow (Proxy @AppRegistry) connStr "arbiter" Mig.defaultMigrationConfig
```

**Producer** - enqueues only, no worker configuration:

```haskell
import Arbiter.Core qualified as Arb
import Arbiter.Simple qualified as ArbS
import Control.Monad (void)

ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter" Arb.defaultPoolConfig $ \runDb ->
  runDb $ void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")
```

**Worker** - a separate process:

```haskell
import Arbiter.Worker qualified as Worker
import Control.Monad.IO.Class (liftIO)

main :: IO ()
main = do
  -- One pool of five worker threads. The handler acks each job.
  config <- Worker.manualWorkerConfig 5 processEmail
  Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") config

processEmail
    :: Arb.JobRead EmailPayload
    -> Worker.BatchCallbacks (ArbS.SimpleDb AppRegistry IO) EmailPayload ()
    -> ArbS.SimpleDb AppRegistry IO ()
processEmail job cbs = case Arb.payload job of
  SendWelcome recipient name -> do
    liftIO $ sendEmail recipient ("Welcome, " <> name)
    Worker.ack cbs job
```
