{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}

module Test.Arbiter.Orville.WorkerAdapters
  ( spec
  ) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types
  ( JobRead
  , ObservabilityHooks (..)
  , defaultJob
  , defaultObservabilityHooks
  , payload
  , primaryKey
  )
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue, registrySchema)
import Arbiter.Test.Fixtures (WorkerTestPayload (..))
import Arbiter.Test.Poll (waitUntil, withLinkedAsync)
import Arbiter.Test.Setup qualified as TestSetup
import Arbiter.Worker (runWorkerPoolsIn)
import Arbiter.Worker.Config
  ( BatchCallbacks
  , Outcome (..)
  , WorkerConfig (..)
  , ack
  , ackAll
  , batchedWorkerConfig
  , workerConfig
  )
import Arbiter.Worker.Pool (runWorkerPool)
import Arbiter.Worker.Testing (Settled (..), drainQueue, enqueuedJobs)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Control.Monad.Trans.Reader (ReaderT, runReaderT)
import Data.ByteString (ByteString)
import Data.Foldable (for_, toList)
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.List.NonEmpty (NonEmpty)
import Data.Text (Text)
import Orville.PostgreSQL qualified as O
import Test.Hspec (Spec, afterAll, beforeAll, it, shouldBe, shouldMatchList, shouldSatisfy)
import UnliftIO.Exception (Exception, throwIO, try)

import Arbiter.Orville.OrvilleDb (OrvilleEnv, runOrvilleDb, toOrvilleEnv)
import Arbiter.Orville.Worker (orvilleBatchedHandler, orvilleHandler, orvilleHooks, withOrvilleDb)
import Test.Arbiter.Orville.TestHelpers
  ( OrvilleTestEnv
  , TestOrville
  , cleanupOrvilleTest
  , createOrvilleTestEnv
  , destroyOrvilleTestEnv
  , orvillePoolSize
  , runOrvilleTest
  )

type AdapterRegistry =
  Registry
    "arbiter_orville_adapter_test"
    '[Queue "arbiter_orville_adapter_test" WorkerTestPayload]

type Base = ReaderT O.OrvilleState IO

data RollbackAck = RollbackAck
  deriving stock (Show)
  deriving anyclass (Exception)

adapterSchema :: Text
adapterSchema = registrySchema AdapterRegistry

adapterEnv :: OrvilleEnv AdapterRegistry
adapterEnv = toOrvilleEnv AdapterRegistry

spec :: ByteString -> Spec
spec connStr =
  beforeAll
    ( TestSetup.setupOnce connStr adapterSchema adapterSchema True
        >> createOrvilleTestEnv connStr adapterSchema orvillePoolSize
    )
    $ afterAll destroyOrvilleTestEnv
    $ do
      it "commits or rolls back a base-monad Commit with the ack" $ \env -> do
        cleanupOrvilleTest env
        let write = void $ runOrvilleDb adapterEnv (HL.insertJob (defaultJob (SimpleTask "write")))
            handler :: JobRead WorkerTestPayload -> Base (Outcome Base WorkerTestPayload ())
            handler job = pure $ case payload job of
              SimpleTask "keep" -> Commit write
              FailingTask _ -> Commit (write *> throwIO RollbackAck)
              SimpleTask _ -> ReleaseAfter 3600
        config <- workerConfig 1 (orvilleHandler handler)
        void . run env $ HL.insertJobsBatch [defaultJob (FailingTask 1), defaultJob (SimpleTask "keep")]
        settled <- run env (drainQueue config)
        map (payload . fst) settled `shouldBe` [FailingTask 1, SimpleTask "keep"]
        map snd settled `shouldSatisfy` \case
          [Retrying _, Completed] -> True
          _ -> False
        left <- run env (enqueuedJobs WorkerTestPayload)
        map payload left `shouldBe` [FailingTask 1, SimpleTask "write"]

      it "runs a handler and hooks written in the base monad" $ \env -> do
        cleanupOrvilleTest env
        successRef <- newIORef []

        let
          handler :: NonEmpty (JobRead WorkerTestPayload) -> BatchCallbacks Base WorkerTestPayload () -> Base ()
          handler jobs callbacks = ackAll callbacks (toList jobs)

          hooks :: ObservabilityHooks Base WorkerTestPayload
          hooks =
            defaultObservabilityHooks
              { onJobSuccess = \job _ -> liftIO $ atomicModifyIORef' successRef $ \seen -> (payload job : seen, ())
              }

        void . run env $ HL.insertJobsBatch [defaultJob (SimpleTask "a"), defaultJob (SimpleTask "b")]
        config <- batchedWorkerConfig 1 10 (orvilleBatchedHandler handler)

        withLinkedAsync (run env $ runWorkerPool config {pollInterval = 0.05, observabilityHooks = orvilleHooks hooks}) $ \_ -> do
          waitUntil 10_000 $ (== 2) . length <$> readIORef successRef
          readIORef successRef >>= (`shouldMatchList` [SimpleTask "a", SimpleTask "b"])
          remaining <- run env (Admin.countJobs WorkerTestPayload)
          remaining `shouldBe` 0

      it "runs a callback inside the handler's transaction" $ \env -> do
        cleanupOrvilleTest env
        settled <- newEmptyMVar

        let
          handler :: NonEmpty (JobRead WorkerTestPayload) -> BatchCallbacks Base WorkerTestPayload () -> Base ()
          handler jobs callbacks =
            for_ jobs $ \job -> do
              outcome <- try (O.withTransaction (ack callbacks job *> throwIO RollbackAck))
              liftIO $ putMVar settled (primaryKey job, either (\RollbackAck -> True) (const False) outcome)

        void . run env $ HL.insertJobsBatch [defaultJob (SimpleTask "rolled-back")]
        config <- batchedWorkerConfig 1 10 (orvilleBatchedHandler handler)

        withLinkedAsync (run env $ runWorkerPool config {pollInterval = 0.05}) $ \_ -> do
          (jobId, rolledBack) <- takeMVar settled
          rolledBack `shouldBe` True
          stillQueued <- run env (HL.jobExists @WorkerTestPayload jobId)
          stillQueued `shouldBe` True

      it "runs pools over the Orville pool withOrvilleDb opens" $ \env -> do
        cleanupOrvilleTest env
        doneRef <- newIORef []

        let
          handler :: NonEmpty (JobRead WorkerTestPayload) -> BatchCallbacks Base WorkerTestPayload () -> Base ()
          handler jobs callbacks = do
            liftIO $ atomicModifyIORef' doneRef $ \seen -> (map payload (toList jobs) <> seen, ())
            ackAll callbacks (toList jobs)

        void . run env $ HL.insertJob (defaultJob (SimpleTask "bracketed"))
        config <- batchedWorkerConfig 1 10 (orvilleBatchedHandler handler)

        withLinkedAsync
          ( runWorkerPoolsIn
              (withOrvilleDb connStr (\st -> flip runReaderT st . runOrvilleDb adapterEnv))
              config {pollInterval = 0.05}
          )
          $ \_ -> waitUntil 10_000 $ (== [SimpleTask "bracketed"]) <$> readIORef doneRef
  where
    run :: OrvilleTestEnv AdapterRegistry -> TestOrville AdapterRegistry a -> IO a
    run = runOrvilleTest
