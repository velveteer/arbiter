{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Orville.Worker (spec) where

import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, QueueWithResult, RegistrySchema, registrySchema)
import Arbiter.Test.Fixtures (QueueAPayload (..), QueueBPayload (..), WorkerTestPayload (..))
import Arbiter.Test.Setup (addQueueTable, cleanupOnce, setupOnce)
import Arbiter.Test.Worker qualified as TestKit
import Data.ByteString (ByteString)
import Data.Text (Text)
import GHC.TypeLits (KnownSymbol)
import Test.Hspec (Spec, afterAll_, beforeAll, describe, runIO)

import Test.Arbiter.Orville.TestHelpers
  ( OrvilleTestEnv
  , TestOrville
  , cleanupOrvilleTest
  , createOrvilleTestEnv
  , destroyOrvilleTestEnv
  , disableOrvilleListener
  , orvillePoolSize
  , runOrvilleTest
  )

-- | Each suite rebuilds its schema, so the suites share two registries, one per result type.
type ResultRegistry =
  Registry
    "arbiter_orville_worker_test"
    '[QueueWithResult "arbiter_orville_worker_test" WorkerTestPayload (Maybe [Text])]

type UnitRegistry =
  Registry
    "arbiter_orville_worker_unit_test"
    '[Queue "arbiter_orville_worker_unit_test" WorkerTestPayload]

spec :: ByteString -> Spec
spec connStr = do
  describe "Arbiter.Orville.Worker" $ withOrvilleBackend @ResultRegistry connStr TestKit.workerSpec
  describe "Arbiter.Orville.Listener" $ withOrvilleBackend @UnitRegistry connStr TestKit.listenerSpec
  describe "Arbiter.Orville.MultiQueueListener" $ multiQueueSpec connStr
  describe "Arbiter.Orville.Deadline" $ withOrvilleBackend @UnitRegistry connStr TestKit.deadlineSpec
  describe "Arbiter.Orville.Cron" $ withOrvilleBackend @UnitRegistry connStr TestKit.cronSpec
  describe "Arbiter.Orville.ConnectionRecovery" $ withOrvilleBackend @UnitRegistry connStr TestKit.connectionRecoverySpec
  describe "Arbiter.Orville.Lifecycle" $ withOrvilleBackend @ResultRegistry connStr TestKit.lifecycleSpec

-- | Build the schema and one env over a shared pool, then run a suite over the backend.
withOrvilleBackend
  :: forall registry
   . (KnownSymbol (RegistrySchema registry))
  => ByteString
  -> (TestKit.TestBackend WorkerTestPayload (TestOrville registry) (OrvilleTestEnv registry) -> Spec)
  -> Spec
withOrvilleBackend connStr suite =
  beforeAll (setupOnce connStr schema schema True) $ do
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
    , mkEnv = cleanupOrvilleTest env >> pure env
    , pollOnly = disableOrvilleListener
    , mkFreshEnv = cleanupOnce connStr schema schema >> createOrvilleTestEnv connStr schema orvillePoolSize
    , destroyEnv = destroyOrvilleTestEnv
    , runCommand = TestKit.statementCommand
    , runM = runOrvilleTest
    }
  where
    schema = registrySchema registry

mqSchema :: Text
mqSchema = registrySchema OrvilleMultiQRegistry

mqTableA :: Text
mqTableA = "mqo_listen_a"

mqTableB :: Text
mqTableB = "mqo_listen_b"

type OrvilleMultiQRegistry =
  Registry
    "arbiter_orville_mq_test"
    '[ Queue "mqo_listen_a" QueueAPayload
     , Queue "mqo_listen_b" QueueBPayload
     ]

multiQueueSpec :: ByteString -> Spec
multiQueueSpec connStr =
  beforeAll (setupOnce connStr mqSchema mqTableA True >> addQueueTable connStr mqSchema mqTableB True) $
    TestKit.multiQueueListenerSpec backend QueueBPayload
  where
    backend :: TestKit.TestBackend QueueAPayload (TestOrville OrvilleMultiQRegistry) (OrvilleTestEnv OrvilleMultiQRegistry)
    backend =
      TestKit.TestBackend
        { schema = mqSchema
        , table = mqTableA
        , connStr
        , mkSimple = QueueAPayload
        , mkEnv = freshEnv
        , pollOnly = disableOrvilleListener
        , mkFreshEnv = freshEnv
        , destroyEnv = destroyOrvilleTestEnv
        , runCommand = TestKit.statementCommand
        , runM = runOrvilleTest
        }
    freshEnv = do
      cleanupOnce connStr mqSchema mqTableA
      cleanupOnce connStr mqSchema mqTableB
      createOrvilleTestEnv connStr mqTableA orvillePoolSize
