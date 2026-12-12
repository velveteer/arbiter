{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Worker.MultiQueue (spec) where

import Arbiter.Core.Job.Kind (HasKind)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.QueueRegistry (Queue)
import Control.Exception (Exception)
import Control.Monad.IO.Class (MonadIO)
import Data.Aeson (FromJSON, ToJSON)
import Data.Either (isRight)
import Data.Text (Text)
import GHC.Generics (Generic)
import Test.Hspec (Spec, describe, it, shouldBe, shouldSatisfy, shouldThrow)
import UnliftIO (MonadUnliftIO, throwIO)

import Arbiter.Worker
  ( WorkerConfig (..)
  , WorkerPoolSelectionException (..)
  , WorkerPools (..)
  , WorkerState (Running)
  , getWorkerState
  , runSelectedWorkerPools
  , transactionalWorkerConfig
  , validateWorkerConfig
  , workerPoolNames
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

instance HasKind PeerPayload

type FailingRegistry = '[Queue "failing_queue" TaskPayload, Queue "peer_queue" PeerPayload]

-- | The registry's pools as a record.
data FailingWorkers = FailingWorkers
  { failingPool :: WorkerConfig FailingDb TaskPayload
  , peerPool :: WorkerConfig FailingDb PeerPayload
  }
  deriving stock (Generic)
  deriving anyclass (WorkerPools FailingDb)

instance MonadArbiter FailingDb where
  type RegistryOf FailingDb = FailingRegistry
  type Handler FailingDb job result = job -> FailingDb result

  getSchema = throwIO PoolFailure
  executeQuery _ = throwIO PoolFailure
  executeQueryPrepared _ = throwIO PoolFailure
  executeStatement _ = throwIO PoolFailure
  withDbTransaction = id
  runHandlerWithConnection handler job = handler job
  getListener = pure Nothing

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
      workerPoolNames workers `shouldBe` ["failing_queue", "peer_queue"]
      let paced = mapWorkerPools (\cfg -> cfg {pollInterval = 7}) workers
      pollInterval (peerPool paced) `shouldBe` 7
      runFailingDb (runSelectedWorkerPools ["failing_queue", "peer_queue"] workers)
        `shouldThrow` (== PoolFailure)
      getWorkerState (peerPool workers) >>= (`shouldBe` Running)

  describe "worker config" $ do
    it "accepts a poll interval above the stale threshold" $ do
      config <- failingConfig
      validateWorkerConfig config {pollInterval = 600, workerStaleThreshold = 300} `shouldSatisfy` isRight
  where
    failingConfig :: IO (WorkerConfig FailingDb TaskPayload)
    failingConfig = transactionalWorkerConfig 1 (\_ -> pure ())

    peerConfig :: IO (WorkerConfig FailingDb PeerPayload)
    peerConfig = transactionalWorkerConfig 1 (\_ -> pure ())
