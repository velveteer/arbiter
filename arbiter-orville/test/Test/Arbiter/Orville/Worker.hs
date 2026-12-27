{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Orville.Worker
  ( withOrvilleBackend
  , spec
  , deadlineSpec
  , cronSpec
  , reclaimSpec
  , connectionRecoverySpec
  , lifecycleSpec
  ) where

import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, QueueWithResult, RegistrySchema, registrySchema)
import Arbiter.Test.Fixtures (WorkerTestPayload (..))
import Arbiter.Test.Setup qualified as TestSetup
import Arbiter.Test.Worker qualified as TestKit
import Data.ByteString (ByteString)
import Data.Text (Text)
import GHC.TypeLits (KnownSymbol)
import Test.Hspec (Spec, afterAll_, beforeAll, runIO)

import Test.Arbiter.Orville.TestHelpers
  ( OrvilleTestEnv
  , TestOrville
  , cleanupOrvilleTest
  , createOrvilleTestEnv
  , destroyOrvilleTestEnv
  , disableOrvilleListener
  , orvillePoolSize
  , orvilleTestHandler
  , runOrvilleTest
  )

type OrvilleWorkerTestRegistry =
  Registry
    "arbiter_orville_worker_test"
    '[QueueWithResult "arbiter_orville_worker_test" WorkerTestPayload (Maybe [Text])]

spec :: ByteString -> Spec
spec connStr = withOrvilleBackend @OrvilleWorkerTestRegistry connStr TestKit.workerSpec

-- | Build the schema and one env over a shared pool, then run a suite over the backend.
withOrvilleBackend
  :: forall registry
   . (KnownSymbol (RegistrySchema registry))
  => ByteString
  -> (TestKit.TestBackend WorkerTestPayload (TestOrville registry) (OrvilleTestEnv registry) -> Spec)
  -> Spec
withOrvilleBackend connStr suite =
  beforeAll (TestSetup.setupOnce connStr schema schema True) $ do
    env <- runIO (createOrvilleTestEnv connStr schema orvillePoolSize)
    afterAll_ (destroyOrvilleTestEnv env) $ suite (orvilleBackend connStr env)
  where
    schema = registrySchema registry

orvilleBackend
  :: forall registry
   . (KnownSymbol (RegistrySchema registry))
  => ByteString
  -> OrvilleTestEnv registry
  -> TestKit.TestBackend WorkerTestPayload (TestOrville registry) (OrvilleTestEnv registry)
orvilleBackend connStr env =
  TestKit.TestBackend
    { schema
    , table = schema
    , connStr
    , mkSimple = SimpleTask
    , mkFailing = FailingTask
    , mkEnv = cleanupOrvilleTest env >> pure env
    , pollOnly = disableOrvilleListener
    , mkFreshEnv = TestSetup.cleanupOnce connStr schema schema >> createOrvilleTestEnv connStr schema orvillePoolSize
    , destroyEnv = destroyOrvilleTestEnv
    , mkHandler = orvilleTestHandler
    , runCommand = TestKit.statementCommand
    , runM = runOrvilleTest
    }
  where
    schema = registrySchema registry

type OrvilleDeadlineRegistry =
  Registry
    "arbiter_orville_deadline_test"
    '[Queue "arbiter_orville_deadline_test" WorkerTestPayload]

deadlineSpec :: ByteString -> Spec
deadlineSpec connStr = withOrvilleBackend @OrvilleDeadlineRegistry connStr TestKit.deadlineSpec

type OrvilleCronRegistry =
  Registry
    "arbiter_orville_cron_test"
    '[Queue "arbiter_orville_cron_test" WorkerTestPayload]

cronSpec :: ByteString -> Spec
cronSpec connStr = withOrvilleBackend @OrvilleCronRegistry connStr TestKit.cronSpec

type OrvilleReclaimRegistry =
  Registry
    "arbiter_orville_reclaim_test"
    '[Queue "arbiter_orville_reclaim_test" WorkerTestPayload]

reclaimSpec :: ByteString -> Spec
reclaimSpec connStr = withOrvilleBackend @OrvilleReclaimRegistry connStr TestKit.reclaimSpec

type OrvilleRecoveryRegistry =
  Registry
    "arbiter_orville_recovery_test"
    '[Queue "arbiter_orville_recovery_test" WorkerTestPayload]

connectionRecoverySpec :: ByteString -> Spec
connectionRecoverySpec connStr = withOrvilleBackend @OrvilleRecoveryRegistry connStr TestKit.connectionRecoverySpec

type OrvilleLifecycleRegistry =
  Registry
    "arbiter_orville_lifecycle_test"
    '[QueueWithResult "arbiter_orville_lifecycle_test" WorkerTestPayload (Maybe [Text])]

lifecycleSpec :: ByteString -> Spec
lifecycleSpec connStr = withOrvilleBackend @OrvilleLifecycleRegistry connStr TestKit.lifecycleSpec
