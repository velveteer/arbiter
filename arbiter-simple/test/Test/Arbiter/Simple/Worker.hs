{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Simple.Worker (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (JobRead, attempts, defaultJob, setGroupKey)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, QueueWithResult, RegistrySchema, registrySchema)
import Arbiter.Test.Fixtures (QueueAPayload (..), QueueBPayload (..), WorkerTestPayload (..))
import Arbiter.Test.Poll (bumpRef, waitUntil, withLinkedAsync)
import Arbiter.Test.Setup (addQueueTable, cleanupData, cleanupOnce, createPoolOf, createSharedPool, setupOnce)
import Arbiter.Test.Worker qualified as TestKit
import Arbiter.Worker.Config (WorkerConfig (..), transactionalWorkerConfig)
import Arbiter.Worker.Pool (runWorkerPool)
import Control.Concurrent (threadDelay)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.IORef (modifyIORef', newIORef, readIORef)
import Data.Pool (Pool, withResource)
import Data.Text (Text)
import Database.PostgreSQL.Simple (Connection)
import GHC.TypeLits (KnownSymbol)
import Test.Hspec (Spec, afterAll_, beforeAll, describe, it, runIO, shouldBe, shouldReturn)

import Arbiter.Simple
  ( SimpleDb
  , SimpleEnv
  , createSimpleEnv
  , createSimpleEnvWithPool
  , destroySimpleEnv
  , disableListener
  , runSimpleDb
  , useDedicatedListener
  )

-- | A pause for the listener to subscribe.
listenerStartMicros :: Int
listenerStartMicros = 1_000_000

-- | Build the schema and one env over a shared pool, then run a suite over the backend.
withSimpleBackend
  :: forall registry
  ->(KnownSymbol (RegistrySchema registry))
  => ByteString
  -> (TestKit.TestBackend WorkerTestPayload (SimpleDb registry IO) (SimpleEnv registry) -> Spec)
  -> Spec
withSimpleBackend registry connStr suite =
  beforeAll (setupOnce connStr schema schema True) $ do
    pool <- runIO (createSharedPool connStr)
    env <- runIO (createSimpleEnvWithPool registry pool)
    afterAll_ (destroySimpleEnv env) $ suite (simpleBackend connStr pool env)
  where
    schema = registrySchema registry

simpleBackend
  :: forall registry
   . (KnownSymbol (RegistrySchema registry))
  => ByteString
  -> Pool Connection
  -> SimpleEnv registry
  -> TestKit.TestBackend WorkerTestPayload (SimpleDb registry IO) (SimpleEnv registry)
simpleBackend connStr pool env =
  TestKit.TestBackend
    { schema
    , table = schema
    , connStr
    , mkSimple = SimpleTask
    , mkEnv = emptied >> pure env
    , pollOnly = disableListener
    , mkFreshEnv = emptied >> createSimpleEnv registry connStr
    , destroyEnv = destroySimpleEnv
    , runCommand = TestKit.statementCommand
    , runM = runSimpleDb
    }
  where
    schema = registrySchema registry
    emptied = withResource pool (cleanupData schema schema)

-- | Each suite rebuilds its schema, so the suites share two registries, one per result type.
type ResultRegistry =
  Registry
    "arbiter_simple_worker_test"
    '[QueueWithResult "arbiter_simple_worker_test" WorkerTestPayload (Maybe [Text])]

type UnitRegistry =
  Registry
    "arbiter_simple_worker_unit_test"
    '[Queue "arbiter_simple_worker_unit_test" WorkerTestPayload]

spec :: ByteString -> Spec
spec connStr = do
  describe "Arbiter.Simple.Worker" $ withSimpleBackend ResultRegistry connStr TestKit.workerSpec
  describe "Arbiter.Simple.Listener" $ withSimpleBackend UnitRegistry connStr $ \backend -> do
    TestKit.listenerSpec backend
    dedicatedListenerSpec connStr
    poolWaitSpec connStr
  describe "Arbiter.Simple.MultiQueueListener" $ multiQueueSpec connStr
  describe "Arbiter.Simple.Deadline" $ withSimpleBackend UnitRegistry connStr TestKit.deadlineSpec
  describe "Arbiter.Simple.Cron" $ withSimpleBackend UnitRegistry connStr TestKit.cronSpec
  describe "Arbiter.Simple.ConnectionRecovery" $ withSimpleBackend UnitRegistry connStr TestKit.connectionRecoverySpec
  describe "Arbiter.Simple.Lifecycle" $ withSimpleBackend ResultRegistry connStr TestKit.lifecycleSpec

unitSchema :: Text
unitSchema = registrySchema UnitRegistry

-- | A pause for the worker to start its poll loop.
workerStartMicros :: Int
workerStartMicros = 1_000_000

-- | A pause longer than the one-second lease.
pastLeaseMicros :: Int
pastLeaseMicros = 1_500_000

poolWaitSpec :: ByteString -> Spec
poolWaitSpec connStr =
  describe "claim that waits for a pool connection" $
    it "starts the lease after the wait" $ do
      cleanupOnce connStr unitSchema unitSchema
      pool <- createPoolOf 1 connStr
      env <- disableListener <$> createSimpleEnvWithPool UnitRegistry pool
      ran <- newIORef []
      let handler :: JobRead WorkerTestPayload -> SimpleDb UnitRegistry IO ()
          handler job = liftIO $ modifyIORef' ran (attempts job :)
      config <- transactionalWorkerConfig 1 handler
      let workerConfig = config {pollInterval = 0.1, visibilityTimeout = 1, jobHeartbeatInterval = 0.5}
      insertEnv <- createSimpleEnv UnitRegistry connStr
      withLinkedAsync (runSimpleDb env (runWorkerPool workerConfig)) $ \_ -> do
        threadDelay workerStartMicros
        withResource pool $ \_ -> do
          void $ runSimpleDb insertEnv (HL.insertJob (defaultJob (SimpleTask "pool-wait")))
          threadDelay pastLeaseMicros
        waitUntil 10_000 $ not . null <$> readIORef ran
      destroySimpleEnv insertEnv
      readIORef ran `shouldReturn` [1]
      destroySimpleEnv env

dedicatedListenerSpec :: ByteString -> Spec
dedicatedListenerSpec connStr =
  describe "dedicated listener" $
    it "wakes the dispatcher on a size-1 pool the pool listener would starve" $ do
      cleanupOnce connStr unitSchema unitSchema
      pool <- createPoolOf 1 connStr
      env <- useDedicatedListener connStr =<< createSimpleEnvWithPool UnitRegistry pool
      ref <- newIORef (0 :: Int)
      let handler :: JobRead WorkerTestPayload -> SimpleDb UnitRegistry IO ()
          handler _job = liftIO $ bumpRef ref
      config <- transactionalWorkerConfig 1 handler
      let workerConfig = config {workerCount = 1, pollInterval = 300}
      withLinkedAsync (runSimpleDb env $ runWorkerPool workerConfig) $ \_ -> do
        threadDelay listenerStartMicros
        runSimpleDb env
          $ void
          $ HL.insertJob
          $ setGroupKey (Just "g1")
          $ defaultJob (SimpleTask "dedicated")
        waitUntil 5_000 $ (== 1) <$> readIORef ref
        readIORef ref >>= (`shouldBe` 1)
      destroySimpleEnv env

type MultiQRegistry =
  Registry
    "mq_listen_test"
    '[ Queue "mq_listen_a" QueueAPayload
     , Queue "mq_listen_b" QueueBPayload
     ]

mqSchema :: Text
mqSchema = registrySchema MultiQRegistry

mqTableA :: Text
mqTableA = "mq_listen_a"

mqTableB :: Text
mqTableB = "mq_listen_b"

multiQueueSpec :: ByteString -> Spec
multiQueueSpec connStr =
  beforeAll (setupOnce connStr mqSchema mqTableA True >> addQueueTable connStr mqSchema mqTableB True) $
    TestKit.multiQueueListenerSpec backend QueueBPayload
  where
    backend =
      TestKit.TestBackend
        { schema = mqSchema
        , table = mqTableA
        , connStr
        , mkSimple = QueueAPayload
        , mkEnv = freshEnv
        , pollOnly = disableListener
        , mkFreshEnv = freshEnv
        , destroyEnv = destroySimpleEnv
        , runCommand = TestKit.statementCommand
        , runM = runSimpleDb
        }
    freshEnv = do
      cleanupOnce connStr mqSchema mqTableA
      cleanupOnce connStr mqSchema mqTableB
      createSimpleEnv MultiQRegistry connStr
