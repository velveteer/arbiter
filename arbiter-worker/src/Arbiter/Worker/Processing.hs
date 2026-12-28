{-# LANGUAGE OverloadedStrings #-}

-- | The worker thread: takes batches off the queue and runs each through
-- "Arbiter.Worker.Batch".
module Arbiter.Worker.Processing
  ( workerLoop
  ) where

import Arbiter.Core.Exceptions (JobForceCancelled (..), displayEx)
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.Threads (micros)
import Control.Exception qualified as E
import Control.Monad (forever)
import Control.Monad.Class.MonadTime.SI (Time)
import Control.Monad.IO.Class (liftIO)
import Data.List.NonEmpty (NonEmpty)
import Data.Time (NominalDiffTime)
import UnliftIO
  ( MonadUnliftIO
  , atomically
  , finally
  , mask
  )
import UnliftIO.Concurrent (threadDelay)
import UnliftIO.Exception (isAsyncException)

import Arbiter.Worker.Batch (newHandoff, runBatch)
import Arbiter.Worker.Config
import Arbiter.Worker.Heartbeat (PoolGuard)
import Arbiter.Worker.Logger
import Arbiter.Worker.Settlement (PoolEffects, PoolMode, batchLog)
import Arbiter.Worker.WorkQueue (WorkQueue, finishWork, popWork)

-- | The pause after a batch escapes with an unexpected exception.
exceptionPause :: NominalDiffTime
exceptionPause = 2

-- | Main loop for a single worker thread.
workerLoop
  :: forall payload m
   . (MonadUnliftIO m)
  => WorkerConfig m payload
  -> PoolGuard payload
  -> PoolMode m payload
  -> PoolEffects m payload
  -> WorkQueue (Time, NonEmpty (Job.JobRead payload))
  -> m ()
workerLoop config guard mode effectsFor workQueue =
  forever $ mask $ \restore -> do
    -- Mask covers the window between taking a batch (which moves it from queued
    -- to busy) and entering the finally block that frees the busy slot.
    (claimedAt, jobBatch) <- popWork workQueue

    let process = do
          handoff <- liftIO (newHandoff guard claimedAt)
          result <- restore (liftIO (E.try (runBatch (effectsFor jobBatch) guard mode handoff jobBatch)))
          case result of
            Right () -> pure ()
            Left exception
              | Just JobForceCancelled {} <- E.fromException exception -> pure ()
              | isAsyncException exception -> liftIO (E.throwIO exception)
              | otherwise -> do
                  tryLog (batchLog config jobBatch) Error $ "Worker exception: " <> displayEx exception
                  threadDelay (micros exceptionPause)
    process `finally` atomically (finishWork workQueue)
