{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

-- | poolConfigForWorkers sizes the pool to the enabled workers.
module Test.Arbiter.Simple.PoolSizing (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (defaultJob)
import Arbiter.Core.MonadArbiter (JobHandler)
import Arbiter.Core.PoolConfig (poolSize)
import Arbiter.Core.QueueRegistry (Queue)
import Arbiter.Test.Fixtures (WorkerTestPayload (..))
import Arbiter.Test.Poll (bumpRef, waitUntil)
import Arbiter.Test.Setup (cleanupOnce, setupOnce)
import Arbiter.Worker (namedWorkerPool, poolConfigForWorkers, runWorkerPools)
import Arbiter.Worker.BackoffStrategy (Jitter (NoJitter))
import Arbiter.Worker.Config
  ( WorkerConfig (..)
  , batchedWorkerConfig
  , transactionalWorkerConfig
  , validateWorkerConfig
  )
import Arbiter.Worker.Cron (OverlapPolicy (SkipOverlap), cronJob)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.Either (isLeft)
import Data.Foldable (for_)
import Data.IORef (newIORef, readIORef)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import Test.Hspec (Spec, beforeAll, describe, it, shouldBe, shouldSatisfy)
import UnliftIO.Async (withAsync)

import Arbiter.Simple
  ( SimpleDb
  , createSimpleEnv
  , createSimpleEnvWithConfig
  , destroySimpleEnv
  , runSimpleDb
  )

type SizingTestRegistry = '[Queue "arbiter_worker_sizing_test" WorkerTestPayload]

testSchema :: Text
testSchema = "arbiter_worker_sizing_test"

-- | Handler threads of the sized pool.
sizedWorkers :: Int
sizedWorkers = 3

-- | Pool connections each handler thread needs.
connectionsPerWorker :: Int
connectionsPerWorker = 2

-- | Pool connections the listener holds.
listenerConnections :: Int
listenerConnections = 1

spec :: ByteString -> Spec
spec connStr = do
  describe "worker configuration" $ do
    it "rejects a non-positive worker count" $ do
      let handler :: JobHandler (SimpleDb SizingTestRegistry IO) WorkerTestPayload ()
          handler _conn _job = pure ()
      config <- transactionalWorkerConfig 0 handler :: IO (WorkerConfig (SimpleDb SizingTestRegistry IO) WorkerTestPayload)
      validateWorkerConfig config `shouldSatisfy` isLeft

    it "rejects a non-positive handler batch size" $ do
      config <-
        batchedWorkerConfig 1 0 (\_ _ -> pure ())
          :: IO (WorkerConfig (SimpleDb SizingTestRegistry IO) WorkerTestPayload)
      validateWorkerConfig config `shouldSatisfy` isLeft

    it "rejects a heartbeat that can outlive visibility" $ do
      let handler :: JobHandler (SimpleDb SizingTestRegistry IO) WorkerTestPayload ()
          handler _conn _job = pure ()
      config <- transactionalWorkerConfig 1 handler :: IO (WorkerConfig (SimpleDb SizingTestRegistry IO) WorkerTestPayload)
      validateWorkerConfig config {jobHeartbeatInterval = visibilityTimeout config} `shouldSatisfy` isLeft

    it "rejects a retired cron schedule still in cronJobs" $ do
      let handler :: JobHandler (SimpleDb SizingTestRegistry IO) WorkerTestPayload ()
          handler _conn _job = pure ()
      Right nightly <- pure (cronJob "nightly" "0 3 * * *" SkipOverlap (\_ _ -> defaultJob (SimpleTask "nightly")))
      config <- transactionalWorkerConfig 1 handler :: IO (WorkerConfig (SimpleDb SizingTestRegistry IO) WorkerTestPayload)
      validateWorkerConfig config {cronJobs = [nightly], retiredCronJobs = ["nightly"]} `shouldSatisfy` isLeft

  beforeAll (setupOnce connStr testSchema testSchema True) $
    describe "pool sizing" $
      it "sizes the pool for the workers and processes jobs" $ do
        cleanupOnce connStr testSchema testSchema
        ref <- newIORef (0 :: Int)
        let handler :: JobHandler (SimpleDb SizingTestRegistry IO) WorkerTestPayload ()
            handler _conn _job = liftIO $ bumpRef ref
        config <- transactionalWorkerConfig sizedWorkers handler
        let pools = [namedWorkerPool config {pollInterval = 0.2, jitter = NoJitter}]
        poolCfg <- poolConfigForWorkers pools
        poolSize poolCfg `shouldBe` connectionsPerWorker * sizedWorkers + listenerConnections
        env <- createSimpleEnvWithConfig (Proxy @SizingTestRegistry) connStr testSchema poolCfg
        withAsync (runSimpleDb env $ runWorkerPools pools) $ \_ -> do
          producer <- createSimpleEnv (Proxy @SizingTestRegistry) connStr testSchema
          for_ [1 :: Int .. 6] $ \jobIndex ->
            runSimpleDb producer
              $ void
              $ HL.insertJob (defaultJob (SimpleTask (T.pack ("sizing " <> show jobIndex))))
          waitUntil 10_000 $ (== 6) <$> readIORef ref
          readIORef ref >>= (`shouldBe` 6)
          destroySimpleEnv producer
        destroySimpleEnv env
