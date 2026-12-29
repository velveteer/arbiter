{-# LANGUAGE OverloadedStrings #-}

-- | The pool's dispatcher: claims jobs and hands them to worker threads.
module Arbiter.Worker.Dispatcher
  ( runDispatcher
  , timedClaim
  ) where

import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.Job.Types (JobRead)
import Arbiter.Core.MonadArbiter (MonadArbiter, withHeldConnection)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.Threads (micros)
import Control.Monad (unless, void, when)
import Control.Monad.Class.MonadTime.SI (Time, getMonotonicTime)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (for_, traverse_)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Maybe (fromMaybe)
import Data.Time (NominalDiffTime)
import UnliftIO.STM qualified as STM

import Arbiter.Worker.Config
  ( HandlerMode (..)
  , WorkerConfig (..)
  , WorkerState (..)
  , pulseHeartbeat
  , readEffectiveState
  )
import Arbiter.Worker.Logger (LogLevel (..), newFailureGate, tryLog, tryReported)
import Arbiter.Worker.Logger.Internal (withJobContext)
import Arbiter.Worker.WorkQueue (WorkQueue, awaitFinished, inFlight, pushWork)

-- | Run a claim, with the time read before its statement. The wait for a pool connection
-- comes first, because the lease starts at the statement.
timedClaim :: (MonadArbiter m) => m a -> m (Time, a)
timedClaim claim = withHeldConnection $ (,) <$> liftIO getMonotonicTime <*> claim

-- | Claim up to capacity once at startup, then on each NOTIFY, poll timer or finished
-- worker, until 'ShuttingDown'. A paused pool claims nothing and claims at once when it
-- resumes. The shared hub in "Arbiter.Core.Listen" sets @notified@. Each batch goes on the
-- queue with the time read before its claim statement.
runDispatcher
  :: forall payload m
   . (QueueOperation m payload)
  => WorkerConfig m payload
  -> Int
  -> Ops.JobStatements
  -> WorkQueue (Time, NonEmpty (JobRead payload))
  -> STM.TVar Bool
  -> m ()
runDispatcher config workerCapacity statements workQueue notified = do
  claimGate <- newFailureGate
  deadLetterGate <- newFailureGate
  probeGate <- newFailureGate
  seedGate <- newFailureGate
  retryDelay <- STM.newTVarIO Nothing
  let
    getFreeWorkers :: STM.STM (Maybe Int)
    getFreeWorkers = do
      free <- (workerCapacity -) <$> inFlight workQueue
      pure $ if free > 0 then Just free else Nothing

    claimAndEnqueue :: Int -> m ()
    claimAndEnqueue freeWorkers = do
      let claimSingles = fmap (map (:| [])) <$> Ops.claimJobsCached statements freeWorkers
      eJobs <- tryReported (logConfig config) Error claimGate "Dispatcher claim" . timedClaim $
        case handlerMode config of
          OutcomeMode _ -> claimSingles
          BatchedJobsMode _ _ -> Ops.claimJobsBatchedCached statements freeWorkers
      case eJobs of
        Left _ -> STM.atomically (STM.writeTVar retryDelay Nothing)
        Right (claimedAt, Ops.Claimed {claimedJobs = jobs, rejectedRows = rejected, unseededKeys}) -> do
          pushWork workQueue (map (claimedAt,) jobs)
          traverse_ deadLetter rejected
          unless (null unseededKeys) . void $
            tryReported
              (logConfig config)
              Warning
              seedGate
              "Dispatcher seed of an admission key"
              (Ops.trySeedUnseededKeys unseededKeys)
          if null jobs && null rejected
            then retrySoonIfClaimable
            else STM.atomically (STM.writeTVar retryDelay Nothing)
          -- An all-poison claim proved the queue has rows, so claim again while still running.
          when (null jobs && not (null rejected)) $ do
            state <- STM.atomically (readEffectiveState config)
            when (state == Running) claimOnWakeup
      -- Pulse on every attempt, including a failed claim.
      STM.atomically (pulseHeartbeat config)

    retrySoonIfClaimable :: m ()
    retrySoonIfClaimable = do
      claimable <-
        tryReported (logConfig config) Error probeGate "Dispatcher claimable check" (Ops.hasClaimableWork statements)
      STM.atomically . STM.modifyTVar' retryDelay $ \previous ->
        case claimable of
          Right True -> Just (min (pollInterval config) (maybe contendedRetryDelay (* 2) previous))
          _ -> Nothing

    nextPollDelay :: STM.STM NominalDiffTime
    nextPollDelay = fromMaybe (pollInterval config) <$> STM.readTVar retryDelay

    deadLetter :: Ops.RejectedRow payload -> m ()
    deadLetter rejected@(row, err) = do
      moved <-
        tryReported (logConfig config) Error deadLetterGate "Dead-letter undecodable job" (Ops.deadLetterRejected rejected)
      for_ moved $ \n ->
        when (n > 0) $ tryLog (withJobContext (logConfig config) (row :| [])) Error ("Job moved to the DLQ, " <> err)

    claimOnWakeup :: m ()
    claimOnWakeup = STM.atomically getFreeWorkers >>= traverse_ claimAndEnqueue

    -- The timer reads a fresh delay for each wait.
    awaitWake :: m WorkerState
    awaitWake = do
      timerElapsed <- STM.registerDelay . micros =<< STM.atomically nextPollDelay
      woken <- STM.atomically $ do
        state <- readEffectiveState config
        when (state == Running) $
          takeNotified `STM.orElse` (STM.readTVar timerElapsed >>= STM.checkSTM) `STM.orElse` awaitFinished workQueue
        pure state
      if woken == Paused then STM.atomically awaitResume else pure woken

    takeNotified :: STM.STM ()
    takeNotified = do
      STM.readTVar notified >>= STM.checkSTM
      STM.writeTVar notified False

    awaitResume :: STM.STM WorkerState
    awaitResume = do
      state <- readEffectiveState config
      state <$ STM.checkSTM (state /= Paused)

    serve :: m ()
    serve = do
      state <- awaitWake
      unless (state == ShuttingDown) $ claimOnWakeup *> serve

  startState <- STM.atomically (readEffectiveState config)
  when (startState == Running) claimOnWakeup
  serve

-- | The first wait before claiming again after an empty claim beside claimable work.
-- Each further empty claim doubles it, up to the poll interval.
contendedRetryDelay :: NominalDiffTime
contendedRetryDelay = 0.05
