{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE TypeFamilies #-}

-- | Connection failure recovery tests, instantiated for each backend.
module Arbiter.Test.Worker.ConnectionRecovery (connectionRecoverySpec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Codec (Col (CInt4), col)
import Arbiter.Core.Exceptions (throwDeadLetter)
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.DLQ qualified as DLQ
import Arbiter.Core.Job.Types
  ( defaultJob
  , lastError
  , payload
  , setGroupKey
  , setMaxAttempts
  )
import Arbiter.Core.MonadArbiter (ResultOf, withDbTransaction)
import Arbiter.Worker.Config (WorkerConfig (..), transactionalWorkerConfig)
import Arbiter.Worker.Pool (runWorkerPool)
import Control.Concurrent (threadDelay)
import Control.Monad (void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (traverse_)
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.Text qualified as T
import Test.Hspec
import UnliftIO (bracket)
import UnliftIO.Async (withAsync)

import Arbiter.Test.Poll (bumpRef, waitUntil)
import Arbiter.Test.Setup (backendExists, execQuery, terminateBackendsMatching, terminatePid)
import Arbiter.Test.Worker.Backend (TestBackend (..))

-- | A pause for the workers to reconnect after the kill.
reconnectMicros :: Int
reconnectMicros = 7_000_000

-- | Connection recovery suite. The queue under test declares @()@ as its result type.
-- It terminates other connections on the database whose query names the schema.
connectionRecoverySpec
  :: forall payload m env
   . ( Eq payload
     , QueueOperation m payload
     , ResultOf m payload ~ ()
     )
  => TestBackend payload m env
  -> Spec
connectionRecoverySpec TestBackend {schema, connStr, mkSimple, mkFreshEnv, destroyEnv, runM} =
  around (bracket ((,) <$> mkFreshEnv <*> mkFreshEnv) (\(env, spare) -> destroyEnv env >> destroyEnv spare)) $
    describe "Connection Recovery" $ do
      it "processes jobs inserted before and after a connection kill" $ \(env, spare) -> do
        completedRef <- newIORef (0 :: Int)

        let handler _job = liftIO $ bumpRef completedRef

        traverse_
          ( \jobIndex ->
              runM env
                $ void
                $ HL.insertJob
                $ setGroupKey (Just "g1")
                $ defaultJob (mkSimple (T.pack $ "Pre-kill " <> show jobIndex))
          )
          [1 :: Int .. 3]

        config :: WorkerConfig m payload <- transactionalWorkerConfig 10 handler
        let workerConfig =
              config
                { workerCount = 1
                , pollInterval = 0.2
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil 10_000 $ (== 3) <$> readIORef completedRef

          preKillCompleted <- readIORef completedRef
          preKillCompleted `shouldBe` 3

          terminateBackendsMatching connStr ("%" <> schema <> "%")

          threadDelay reconnectMicros

          insertJobsDirect
            spare
            [ mkSimple "Post-kill 1"
            , mkSimple "Post-kill 2"
            , mkSimple "Post-kill 3"
            ]

          waitUntil 10_000 $ (== 6) <$> readIORef completedRef

          completed <- readIORef completedRef
          completed `shouldBe` 6

      it "retries job after worker ack fails due to terminated connection" $ \(env, _) -> do
        completedRef <- newIORef (0 :: Int)
        killOnceRef <- newIORef True

        let handler job = do
              when (payload job == mkSimple "slow") $ do
                shouldKill <- liftIO $ atomicModifyIORef' killOnceRef $ \armed -> (False, armed)
                when shouldKill $ do
                  myPid <- execQuery "SELECT pg_backend_pid() AS pid" [] (col "pid" CInt4)
                  liftIO $ traverse_ (terminatePid connStr) myPid
              liftIO $ bumpRef completedRef

        runM env
          $ void
          $ HL.insertJob
          $ setMaxAttempts (Just 3)
          $ setGroupKey (Just "g1")
          $ defaultJob (mkSimple "slow")

        config :: WorkerConfig m payload <- transactionalWorkerConfig 10 handler
        let workerConfig =
              config
                { workerCount = 1
                , pollInterval = 0.2
                }

        withAsync (runM env $ runWorkerPool workerConfig) $ \_ -> do
          waitUntil 15_000 $ (== 2) <$> readIORef completedRef

          completed <- readIORef completedRef
          completed `shouldBe` 2

          let remainingCount =
                length <$> runM env (Admin.listJobs (type payload) 10 0)
          waitUntil 10_000 $ (== 0) <$> remainingCount

          remaining <- remainingCount
          remaining `shouldBe` 0

      it "keeps the handler's own failure when its connection is terminated" $ \(env, _) -> do
        let handler _job = do
              myPid <- execQuery "SELECT pg_backend_pid() AS pid" [] (col "pid" CInt4)
              liftIO $ do
                traverse_ (terminatePid connStr) myPid
                traverse_ (waitUntil 10_000 . fmap not . backendExists connStr) myPid
              throwDeadLetter "bad input"

        runM env $ void $ HL.insertJob $ setMaxAttempts (Just 3) $ defaultJob (mkSimple "doomed")

        config :: WorkerConfig m payload <- transactionalWorkerConfig 1 handler

        let deadLetters = runM env (Admin.listDLQJobs (type payload) 10 0)
        withAsync (runM env $ runWorkerPool config {pollInterval = 0.2}) $ \_ ->
          waitUntil 10_000 $ not . null <$> deadLetters
        map (lastError . DLQ.jobSnapshot) <$> deadLetters `shouldReturn` [Just "bad input"]
  where
    insertJobsDirect :: env -> [payload] -> IO ()
    insertJobsDirect spare payloads =
      runM spare
        $ withDbTransaction
        $ traverse_ (void . HL.insertJob . setGroupKey (Just "g1") . defaultJob) payloads
