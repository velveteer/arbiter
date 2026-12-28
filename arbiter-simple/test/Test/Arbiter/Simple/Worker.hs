{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Simple.Worker
  ( spec
  , listenerSpec
  , multiQueueSpec
  , deadlineSpec
  , cronSpec
  , reclaimSpec
  , connectionRecoverySpec
  , lifecycleSpec
  ) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (attempts, defaultJob, setGroupKey)
import Arbiter.Core.MonadArbiter (JobHandler)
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
import Data.Text (Text, pack)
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
    , mkFailing = FailingTask
    , mkEnv = emptied >> pure env
    , pollOnly = disableListener
    , mkFreshEnv = emptied >> createSimpleEnv registry connStr
    , destroyEnv = destroySimpleEnv
    , mkHandler = TestKit.plainHandler
    , runCommand = TestKit.statementCommand
    , runM = runSimpleDb
    }
  where
    schema = registrySchema registry
    emptied = withResource pool (cleanupData schema schema)

type WorkerTestRegistry =
  Registry
    "arbiter_worker_test"
    '[QueueWithResult "arbiter_worker_test" WorkerTestPayload (Maybe [Text])]

spec :: ByteString -> Spec
spec connStr = withSimpleBackend WorkerTestRegistry connStr TestKit.workerSpec

listenSchema :: Text
listenSchema = registrySchema ListenTestRegistry

type ListenTestRegistry =
  Registry
    "arbiter_worker_listen_test"
    '[Queue "arbiter_worker_listen_test" WorkerTestPayload]

listenerSpec :: ByteString -> Spec
listenerSpec connStr =
  withSimpleBackend ListenTestRegistry connStr $ \backend -> do
    TestKit.listenerSpec backend
    dedicatedListenerSpec connStr
    poolWaitSpec connStr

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
      cleanupOnce connStr listenSchema listenSchema
      pool <- createPoolOf 1 connStr
      env <- disableListener <$> createSimpleEnvWithPool ListenTestRegistry pool
      ran <- newIORef []
      let handler :: JobHandler (SimpleDb ListenTestRegistry IO) WorkerTestPayload ()
          handler _conn job = liftIO $ modifyIORef' ran (attempts job :)
      config <- transactionalWorkerConfig 1 handler
      let workerConfig = config {pollInterval = 0.1, visibilityTimeout = 1, jobHeartbeatInterval = 0.5}
      insertEnv <- createSimpleEnv ListenTestRegistry connStr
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
      cleanupOnce connStr listenSchema listenSchema
      pool <- createPoolOf 1 connStr
      env <- useDedicatedListener connStr =<< createSimpleEnvWithPool ListenTestRegistry pool
      ref <- newIORef (0 :: Int)
      let handler :: JobHandler (SimpleDb ListenTestRegistry IO) WorkerTestPayload ()
          handler _conn _job = liftIO $ bumpRef ref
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
    TestKit.multiQueueListenerSpec backend mqTableB QueueBPayload TestKit.plainHandler
  where
    backend =
      TestKit.TestBackend
        { schema = mqSchema
        , table = mqTableA
        , connStr
        , mkSimple = QueueAPayload
        , mkFailing = QueueAPayload . pack . show
        , mkEnv = freshEnv
        , pollOnly = disableListener
        , mkFreshEnv = freshEnv
        , destroyEnv = destroySimpleEnv
        , mkHandler = TestKit.plainHandler
        , runCommand = TestKit.statementCommand
        , runM = runSimpleDb
        }
    freshEnv = do
      cleanupOnce connStr mqSchema mqTableA
      cleanupOnce connStr mqSchema mqTableB
      createSimpleEnv MultiQRegistry connStr

type DeadlineRegistry =
  Registry
    "arbiter_worker_deadline_test"
    '[Queue "arbiter_worker_deadline_test" WorkerTestPayload]

deadlineSpec :: ByteString -> Spec
deadlineSpec connStr = withSimpleBackend DeadlineRegistry connStr TestKit.deadlineSpec

type CronRegistry =
  Registry
    "arbiter_cron_test"
    '[Queue "arbiter_cron_test" WorkerTestPayload]

cronSpec :: ByteString -> Spec
cronSpec connStr = withSimpleBackend CronRegistry connStr TestKit.cronSpec

type ReclaimRegistry =
  Registry
    "arbiter_worker_concurrency_test"
    '[Queue "arbiter_worker_concurrency_test" WorkerTestPayload]

reclaimSpec :: ByteString -> Spec
reclaimSpec connStr = withSimpleBackend ReclaimRegistry connStr TestKit.reclaimSpec

type RecoveryRegistry =
  Registry
    "arbiter_worker_recovery_test"
    '[Queue "arbiter_worker_recovery_test" WorkerTestPayload]

connectionRecoverySpec :: ByteString -> Spec
connectionRecoverySpec connStr =
  withSimpleBackend RecoveryRegistry connStr TestKit.connectionRecoverySpec

type LifecycleRegistry =
  Registry
    "arbiter_worker_lifecycle_test"
    '[QueueWithResult "arbiter_worker_lifecycle_test" WorkerTestPayload (Maybe [Text])]

lifecycleSpec :: ByteString -> Spec
lifecycleSpec connStr = withSimpleBackend LifecycleRegistry connStr TestKit.lifecycleSpec
