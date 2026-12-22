{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

-- | poolConfigForWorkers and runWorkerPoolsIn size the pool to the enabled workers.
module Test.Arbiter.Simple.PoolSizing (spec) where

import Arbiter.Core.Concurrency.Spec (HasConcurrency)
import Arbiter.Core.Cron (HasCron (..), schedule)
import Arbiter.Core.Defaults (Defaults (..))
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Kind (HasKind)
import Arbiter.Core.Job.Types (defaultJob)
import Arbiter.Core.MonadArbiter (JobHandler)
import Arbiter.Core.PoolConfig (PoolConfig, defaultPoolConfig, poolSize)
import Arbiter.Core.QueueRegistry (Queue)
import Arbiter.Core.RateLimit.Spec (HasRateLimit)
import Arbiter.Test.Fixtures (WorkerTestPayload (..))
import Arbiter.Test.Poll (bumpRef, waitUntil)
import Arbiter.Test.Setup (cleanupOnce, setupOnce)
import Arbiter.Worker
  ( poolConfigForWorkers
  , runWorkerPoolsIn
  )
import Arbiter.Worker.Config
  ( WorkerConfig (..)
  , batchedWorkerConfig
  , transactionalWorkerConfig
  , validateWorkerConfig
  )
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.Either (isLeft)
import Data.Foldable (for_)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import GHC.Generics (Generic)
import Test.Hspec (Spec, beforeAll, describe, it, shouldBe, shouldSatisfy)
import UnliftIO.Async (withAsync)

import Arbiter.Simple
  ( SimpleDb
  , withSimpleDb
  )

type SizingTestRegistry = '[Queue "arbiter_worker_sizing_test" WorkerTestPayload]

newtype SizingCronPayload = SizingCronPayload Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasKind, HasRateLimit) via (Defaults SizingCronPayload)

instance HasCron SizingCronPayload where
  cronSchedules = [schedule "sizing-nightly" "0 3 * * *" (\_kind _tick -> defaultJob (SizingCronPayload "nightly"))]

type SizingCronRegistry = '[Queue "arbiter_worker_sizing_test" SizingCronPayload]

testSchema :: Text
testSchema = "arbiter_worker_sizing_test"

-- | Handler threads of the sized pool.
sizedWorkers :: Int
sizedWorkers = 3

-- | Pool connections each handler thread needs.
connectionsPerWorker :: Int
connectionsPerWorker = 1

-- | Pool connections each pool's background threads need.
backgroundConnections :: Int
backgroundConnections = 4

-- | Pool connections the run's reaper needs.
reaperConnections :: Int
reaperConnections = 1

-- | Pool connections the listener holds.
listenerConnections :: Int
listenerConnections = 1

-- | Pool connections arbiter-otel's gauge loop holds.
gaugeConnections :: Int
gaugeConnections = 1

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

    it "adds a connection for a pool that fires cron schedules" $ do
      let handler :: JobHandler (SimpleDb SizingTestRegistry IO) WorkerTestPayload ()
          handler _conn _job = pure ()
          cronHandler :: JobHandler (SimpleDb SizingCronRegistry IO) SizingCronPayload ()
          cronHandler _conn _job = pure ()
      plainConfig <-
        transactionalWorkerConfig sizedWorkers handler
          :: IO (WorkerConfig (SimpleDb SizingTestRegistry IO) WorkerTestPayload)
      cronConfig <-
        transactionalWorkerConfig sizedWorkers cronHandler
          :: IO (WorkerConfig (SimpleDb SizingCronRegistry IO) SizingCronPayload)
      plain <- poolConfigForWorkers plainConfig
      withCron <- poolConfigForWorkers cronConfig
      poolSize withCron `shouldBe` poolSize plain + 1
      cronOff <- poolConfigForWorkers cronConfig {cronEnabled = False}
      poolSize cronOff `shouldBe` poolSize plain

  beforeAll (setupOnce connStr testSchema testSchema True) $
    describe "pool sizing" $
      it "sizes the pool for the workers and processes jobs" $ do
        cleanupOnce connStr testSchema testSchema
        ref <- newIORef (0 :: Int)
        let handler :: JobHandler (SimpleDb SizingTestRegistry IO) WorkerTestPayload ()
            handler _conn _job = liftIO $ bumpRef ref
        config <- transactionalWorkerConfig sizedWorkers handler
        sizedRef <- newIORef (Nothing :: Maybe PoolConfig)
        let pools = config {pollInterval = 0.2}
            sizedWorkerRun =
              runWorkerPoolsIn
                ( \poolCfg body -> do
                    writeIORef sizedRef (Just poolCfg)
                    withSimpleDb (Proxy @SizingTestRegistry) connStr testSchema poolCfg body
                )
                pools
        withAsync sizedWorkerRun $ \_ ->
          withSimpleDb (Proxy @SizingTestRegistry) connStr testSchema defaultPoolConfig $ \run -> do
            for_ [1 :: Int .. 6] $ \jobIndex ->
              run
                $ void
                $ HL.insertJob (defaultJob (SimpleTask (T.pack ("sizing " <> show jobIndex))))
            waitUntil 10_000 $ (== 6) <$> readIORef ref
            readIORef ref >>= (`shouldBe` 6)
        fmap poolSize <$> readIORef sizedRef
          >>= ( `shouldBe`
                  Just
                    (connectionsPerWorker * sizedWorkers + backgroundConnections + reaperConnections + listenerConnections + gaugeConnections)
              )
