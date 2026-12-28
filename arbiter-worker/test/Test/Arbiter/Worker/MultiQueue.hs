{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Worker.MultiQueue (spec) where

import Arbiter.Core.Job.Kind (constructorKinds)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Control.Concurrent (threadDelay)
import Control.Exception (Exception, bracket_)
import Control.Monad (filterM)
import Control.Monad.IO.Class (MonadIO)
import Data.Aeson (FromJSON, ToJSON)
import Data.Either (isRight)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.List (isPrefixOf)
import Data.Text (Text)
import GHC.Conc.Sync (ThreadStatus (..), listThreads, threadLabel, threadStatus)
import GHC.Generics (Generic)
import System.Environment (setEnv, unsetEnv)
import Test.Hspec (Spec, describe, it, shouldBe, shouldReturn, shouldSatisfy, shouldThrow)
import UnliftIO (MonadUnliftIO, throwIO)
import UnliftIO.Async (cancel, withAsync)

import Arbiter.Worker
  ( MaintenanceConfig (..)
  , WithMaintenance
  , WorkerConfig (..)
  , WorkerConfigException (..)
  , WorkerPoolSelectionException (..)
  , WorkerPools (..)
  , WorkerState (Running, ShuttingDown)
  , getListenerReady
  , getWorkerState
  , poolConfigForWorkers
  , runSelectedWorkerPools
  , runWorkerPools
  , runWorkerPoolsIn
  , shutdownWorkerPools
  , transactionalWorkerConfig
  , validateWorkerConfig
  , withMaintenance
  , workerPoolsMaintenance
  )
import Test.Arbiter.Worker.Fixtures (TaskPayload)

newtype FailingDb a = FailingDb {runFailingDb :: IO a}
  deriving newtype (Applicative, Functor, Monad, MonadFail, MonadIO, MonadUnliftIO)

data PoolFailure = PoolFailure
  deriving stock (Eq, Show)
  deriving anyclass (Exception)

-- | The payload of a second queue.
newtype PeerPayload = PeerTask Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

instance QueuePayload PeerPayload where
  jobKinds = constructorKinds

type FailingRegistry =
  Registry
    "arbiter"
    '[Queue "failing_queue" TaskPayload, Queue "peer_queue" PeerPayload]

-- | The registry's pools as a record.
data FailingWorkers = FailingWorkers
  { failingPool :: WorkerConfig FailingDb TaskPayload
  , peerPool :: WorkerConfig FailingDb PeerPayload
  }
  deriving stock (Generic)
  deriving anyclass (WorkerPools FailingDb)

-- | A record with reaper settings on one field.
data PacedWorkers = PacedWorkers
  { plainPool :: WorkerConfig FailingDb TaskPayload
  , pacedPool :: WithMaintenance FailingDb (WorkerConfig FailingDb PeerPayload)
  }
  deriving stock (Generic)
  deriving anyclass (WorkerPools FailingDb)

instance MonadArbiter FailingDb where
  type RegistryOf FailingDb = FailingRegistry
  type Handler FailingDb job result = job -> FailingDb result

  executeQuery _ = throwIO PoolFailure
  executeQueryPrepared _ = throwIO PoolFailure
  executeStatement _ = throwIO PoolFailure
  withDbTransaction = id
  withHeldConnection = id
  runHandlerWithConnection handler job = handler job
  getListener = throwIO PoolFailure

-- | A database with no jobs. Its pools run until stopped.
newtype IdleDb a = IdleDb {runIdleDb :: IO a}
  deriving newtype (Applicative, Functor, Monad, MonadFail, MonadIO, MonadUnliftIO)

instance MonadArbiter IdleDb where
  type RegistryOf IdleDb = FailingRegistry
  type Handler IdleDb job result = job -> IdleDb result

  executeQuery _ = pure []
  executeQueryPrepared _ = pure []
  executeStatement _ = pure 0
  withDbTransaction = id
  withHeldConnection = id
  runHandlerWithConnection handler job = handler job
  getListener = pure Nothing

-- | Run with @ARBITER_ENABLED_QUEUES@ set to the value.
withEnabledQueues :: String -> IO a -> IO a
withEnabledQueues value = bracket_ (setEnv "ARBITER_ENABLED_QUEUES" value) (unsetEnv "ARBITER_ENABLED_QUEUES")

-- | The pool config a bracket receives from 'runWorkerPoolsIn'.
spec :: Spec
spec = do
  describe "multi-pool lifecycle" $ do
    it "rejects selected queues without a configured pool" $ do
      config <- failingConfig
      runFailingDb (runSelectedWorkerPools ["missing_queue"] config)
        `shouldThrow` (\(WorkerPoolSelectionException message) -> message == "No worker pool configured for: missing_queue")

    it "rethrows the first pool failure and leaves every pool ready to run again" $ do
      first <- failingConfig
      peer <- peerConfig
      let pools = (first, peer)
      runFailingDb (runSelectedWorkerPools ["failing_queue", "peer_queue"] pools)
        `shouldThrow` (== PoolFailure)
      getWorkerState first >>= (`shouldBe` Running)
      getWorkerState peer >>= (`shouldBe` Running)

    it "runs a record of pools" $ do
      workers <- FailingWorkers <$> failingConfig <*> peerConfig
      let paced = mapWorkerPools (\cfg -> cfg {pollInterval = 7}) workers
      pollInterval (peerPool paced) `shouldBe` 7
      runFailingDb (runSelectedWorkerPools ["failing_queue", "peer_queue"] workers)
        `shouldThrow` (== PoolFailure)
      getWorkerState (peerPool workers) >>= (`shouldBe` Running)

  describe "ARBITER_ENABLED_QUEUES" $ do
    it "sizes the database pool for the selected pools only" $ do
      first <- failingConfig
      peer <- peerConfig
      alone <- poolConfigForWorkers peer
      withEnabledQueues "peer_queue" (poolConfigForWorkers (first, peer)) `shouldReturn` alone

    it "selects every pool when blank" $ do
      first <- failingConfig
      peer <- peerConfig
      every <- poolConfigForWorkers (first, peer)
      withEnabledQueues "  " (poolConfigForWorkers (first, peer)) `shouldReturn` every

    it "passes the selected size to the bracket" $ do
      first <- failingConfig
      peer <- peerConfig
      alone <- poolConfigForWorkers peer
      received <- newIORef Nothing
      withEnabledQueues "peer_queue" $
        runWorkerPoolsIn (\poolCfg _ -> writeIORef received (Just poolCfg)) (first, peer)
      readIORef received `shouldReturn` Just alone

    it "rejects an unknown queue name" $ do
      first <- failingConfig
      withEnabledQueues "peer_queue,nope" (runFailingDb (runWorkerPools first))
        `shouldThrow` (== WorkerPoolSelectionException "Unknown queue names in ARBITER_ENABLED_QUEUES: nope")

    it "rejects a value that names no queues" $ do
      first <- failingConfig
      withEnabledQueues " , " (poolConfigForWorkers first)
        `shouldThrow` (== WorkerPoolSelectionException "ARBITER_ENABLED_QUEUES is set but names no queues")

    it "rejects a selected queue with no pool" $ do
      first <- failingConfig
      withEnabledQueues "peer_queue" (poolConfigForWorkers first)
        `shouldThrow` (== WorkerPoolSelectionException "No worker pool configured for: peer_queue")

  describe "cancelled multi-pool run" $ do
    it "leaves every pool ready to run again" $ do
      first <- transactionalWorkerConfig 1 (\_ -> pure ()) :: IO (WorkerConfig IdleDb TaskPayload)
      peer <- transactionalWorkerConfig 1 (\_ -> pure ()) :: IO (WorkerConfig IdleDb PeerPayload)
      let pools = (first, peer)
          runAndCancel = withAsync (runIdleDb (runSelectedWorkerPools ["failing_queue", "peer_queue"] pools)) $ \run -> do
            threadDelay 200000
            shutdownWorkerPools pools
            getWorkerState peer `shouldReturn` ShuttingDown
            cancel run
            getWorkerState first `shouldReturn` Running
            getWorkerState peer `shouldReturn` Running
            getListenerReady first `shouldReturn` False
            getListenerReady peer `shouldReturn` False
      runAndCancel
      runAndCancel

  describe "run reaper" $ do
    it "runs one reaper for all the run's pools" $ do
      first <- transactionalWorkerConfig 1 (\_ -> pure ()) :: IO (WorkerConfig IdleDb TaskPayload)
      peer <- transactionalWorkerConfig 1 (\_ -> pure ()) :: IO (WorkerConfig IdleDb PeerPayload)
      withAsync (runIdleDb (runSelectedWorkerPools ["failing_queue", "peer_queue"] (first, peer))) $ \_ -> do
        threadDelay 200000
        live <- filterM (fmap (`notElem` [ThreadFinished, ThreadDied]) . threadStatus) =<< listThreads
        labels <- traverse threadLabel live
        length (filter (maybe False ("arbiter:reaper" `isPrefixOf`)) labels) `shouldBe` 1

    it "rejects a non-positive reaper interval before any pool starts" $ do
      first <- failingConfig
      runFailingDb (runWorkerPools (withMaintenance (\cfg -> cfg {maintenanceInterval = 0}) first))
        `shouldThrow` (\(WorkerConfigException _) -> True)

    it "applies an outer withMaintenance after an inner one" $ do
      first <- failingConfig
      let inner = withMaintenance (\cfg -> cfg {maintenanceInterval = 10}) first
          outer = withMaintenance (\cfg -> cfg {maintenanceInterval = maintenanceInterval cfg * 2}) inner
      maintenanceInterval (workerPoolsMaintenance outer) `shouldBe` 20

    it "applies the withMaintenance of each pool in a tuple, in pool order" $ do
      first <- failingConfig
      peer <- peerConfig
      let pools =
            ( withMaintenance (\cfg -> cfg {maintenanceInterval = 10}) first
            , withMaintenance (\cfg -> cfg {maintenanceInterval = maintenanceInterval cfg * 2}) peer
            )
      maintenanceInterval (workerPoolsMaintenance pools) `shouldBe` 20

    it "applies the withMaintenance of a record field" $ do
      pools <- PacedWorkers <$> failingConfig <*> (withMaintenance (\cfg -> cfg {maintenanceInterval = 10}) <$> peerConfig)
      maintenanceInterval (workerPoolsMaintenance pools) `shouldBe` 10

  describe "worker config" $ do
    it "accepts a poll interval above the stale threshold" $ do
      config <- failingConfig
      validateWorkerConfig config {pollInterval = 600, workerStaleThreshold = 300} `shouldSatisfy` isRight
  where
    failingConfig :: IO (WorkerConfig FailingDb TaskPayload)
    failingConfig = transactionalWorkerConfig 1 (\_ -> pure ())

    peerConfig :: IO (WorkerConfig FailingDb PeerPayload)
    peerConfig = transactionalWorkerConfig 1 (\_ -> pure ())
