-- | The engine suites with their schema setup and cleanup, run over one backend.
module Arbiter.Test.Suites
  ( SuiteBackend (..)
  , concurrencySuite
  , concurrencyLimitSuite
  , rateLimitSuite
  , stateMachineSuite
  ) where

import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.MonadArbiter (HasRegistry)
import Data.ByteString (ByteString)
import Data.Pool (withResource)
import Data.Text (Text)
import Test.Hspec

import Arbiter.Test.Concurrency (concurrencySpec, isolationSpec, raceConditionSpec, serializableByDefault)
import Arbiter.Test.ConcurrencyLimit (CLReg, concurrencyLimitSpec, concurrencyTable)
import Arbiter.Test.ConcurrencyModel (concurrencyModelSpec)
import Arbiter.Test.Fixtures (TestPayload (..))
import Arbiter.Test.RateLimit (RLReg, rateLimitSpec, rateLimitTable, setupRateLimitPolicy)
import Arbiter.Test.Setup
  ( cleanupOnce
  , concurrencyPoolSize
  , createSharedPool
  , setupOnce
  , sharedPoolSize
  , stateMachinePoolSize
  )
import Arbiter.Test.StateMachine (ArbiterC, stateMachineSpec)

-- | How a suite opens an env over a backend's registry and runs actions in it.
data SuiteBackend m env = SuiteBackend
  { suiteSchema :: Text
  -- ^ The registry's schema.
  , openEnv :: Int -> ByteString -> IO env
  -- ^ Open an env with this pool size.
  , runSuite :: forall a. env -> m a -> IO a
  }

-- | Pass the env to each test over emptied tables.
emptied :: ByteString -> Text -> Text -> env -> SpecWith env -> Spec
emptied connStr schemaName table env = before (env <$ cleanupOnce connStr schemaName table)

-- | The claim race and isolation tests. The queue table has the schema's name.
concurrencySuite :: (QueueOperation m TestPayload) => SuiteBackend m env -> ByteString -> Spec
concurrencySuite backend connStr = beforeAll (setupOnce connStr schemaName schemaName False) $ do
  env <- runIO (openEnv backend concurrencyPoolSize connStr)
  strictEnv <- runIO (openEnv backend 1 (serializableByDefault connStr))
  isolationSpec (runSuite backend strictEnv)
  emptied connStr schemaName schemaName env $ do
    concurrencySpec @TestPayload TestMessage (runSuite backend)
    raceConditionSpec @TestPayload TestMessage (runSuite backend)
  where
    schemaName = suiteSchema backend

-- | The concurrency-limit tests and their model.
concurrencyLimitSuite
  :: forall schema m env. (HasRegistry m (CLReg schema)) => SuiteBackend m env -> ByteString -> Spec
concurrencyLimitSuite backend connStr = beforeAll (setupOnce connStr schemaName concurrencyTable False) $ do
  env <- runIO (openEnv backend sharedPoolSize connStr)
  pgPool <- runIO (createSharedPool connStr)
  emptied connStr schemaName concurrencyTable env $ concurrencyLimitSpec (runSuite backend)
  concurrencyModelSpec (runSuite backend env) schemaName (withResource pgPool)
  where
    schemaName = suiteSchema backend

-- | The rate-limit tests, with their policies seeded once.
rateLimitSuite
  :: forall schema m env. (HasRegistry m (RLReg schema)) => SuiteBackend m env -> ByteString -> Spec
rateLimitSuite backend connStr = beforeAll setup $ do
  env <- runIO (openEnv backend sharedPoolSize connStr)
  emptied connStr schemaName rateLimitTable env $ rateLimitSpec (runSuite backend)
  where
    schemaName = suiteSchema backend
    setup = setupOnce connStr schemaName rateLimitTable False >> setupRateLimitPolicy connStr schemaName

-- | The engine property tests. The queue table has the schema's name.
stateMachineSuite :: forall m env. (ArbiterC m) => SuiteBackend m env -> ByteString -> Spec
stateMachineSuite backend connStr = beforeAll (setupOnce connStr schemaName schemaName False) $ do
  env <- runIO (openEnv backend stateMachinePoolSize connStr)
  pgPool <- runIO (createSharedPool connStr)
  stateMachineSpec @m
    (runSuite backend env)
    schemaName
    schemaName
    (withResource pgPool)
    (cleanupOnce connStr schemaName schemaName)
  where
    schemaName = suiteSchema backend
