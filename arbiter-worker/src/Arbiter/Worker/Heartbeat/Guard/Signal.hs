-- | The handler side of the guard: registering a batch, asking for its extend,
-- and asking it to stop.
--
-- A courier thread throws each signal. A masked handler does not stall the
-- guard. Unregister kills the couriers, which revokes a signal still in
-- flight, and drains one that already landed. A second signal within one beat
-- is dropped.
module Arbiter.Worker.Heartbeat.Guard.Signal
  ( guardBatch
  , recheck
  , signal
  , linkedFailure
  ) where

import Arbiter.Core.Exceptions (JobGoneException (..))
import Control.Concurrent.Async (ExceptionInLinkedThread (..))
import Control.Concurrent.Class.MonadSTM (MonadSTM, atomically, modifyTVar', newTVarIO, readTVar, readTVarIO, stateTVar)
import Control.Exception (asyncExceptionFromException, asyncExceptionToException)
import Control.Monad (unless, void, when)
import Control.Monad.Class.MonadFork (MonadFork (..), MonadThread (..))
import Control.Monad.Class.MonadThrow (Exception (..), MonadCatch (..), MonadMask (..), MonadThrow (..), SomeException)
import Control.Monad.Class.MonadTime.SI (MonadMonotonicTime (..), Time, addTime, diffTime)
import Data.Foldable (fold, toList, traverse_)
import Data.Int (Int64)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, maybeToList)
import Data.Set qualified as Set
import UnliftIO.Exception (toSyncException)

import Arbiter.Worker.Heartbeat.Guard.State

-- | A guard signal, rethrown as sync at the handler boundary.
newtype GuardSignal = GuardSignal SomeException
  deriving stock (Show)

instance Exception GuardSignal where
  backtraceDesired _ = False
  toException = asyncExceptionToException
  fromException = asyncExceptionFromException

-- | The failure of an async that the thread linked, as a synchronous exception.
linkedFailure :: SomeException -> Maybe SomeException
linkedFailure exc = do
  ExceptionInLinkedThread _ inner <- fromException exc
  pure (fromMaybe (toSyncException inner) (linkedFailure inner))

-- | Run @action@ on the calling thread with the batch registered with the guard. The failure
-- of an async that the action linked is the action's own failure. A signal already sent
-- replaces that failure.
guardBatch
  :: (MonadFork n, MonadMask n, MonadMonotonicTime n, MonadSTM n)
  => HeartbeatGuard n job
  -> Batch n job
  -> n a
  -> n a
{-# SPECIALIZE guardBatch :: HeartbeatGuard IO job -> Batch IO job -> IO a -> IO a #-}
guardBatch guard batch action =
  asSync (bracket register unregister (\entry -> tryJust linkedFailure action >>= either (linkedFailed entry) pure))
  where
    config = guardConfig guard
    register = do
      now <- getMonotonicTime
      handler <- myThreadId
      let leaseUntil = addTime (configTimeout config) (batchClaimedAt batch)
          firstBeat = addTime (heartbeatWait (configInterval config) True (leaseUntil `diffTime` now)) now
          deadline = (`addTime` now) <$> configMaxDuration config
      -- A delayed claim response or queueing pause can outlive the lease.
      -- Refuse synchronously: an asynchronous fence could lose to a fast handler.
      when (leaseUntil <= now) $
        throwIO (JobGoneException leaseExpiredReason (map (configKey config) (toList (batchJobs batch))))
      status <-
        newTVarIO
          Status
            { leaseAt = leaseUntil
            , beatAt = firstBeat
            , recheckAsked = False
            , leaseLapsed = False
            , deadlineSent = False
            , signalled = Nothing
            , goneSeen = Set.empty
            , couriers = Just []
            }
      atomically $ do
        token <- stateTVar (guardNextToken guard) (\next -> (next, next + 1))
        let entry =
              Guarded
                { guardedToken = token
                , guardedBatch = batch
                , guardedHandler = handler
                , guardedDeadline = deadline
                , guardedStatus = status
                }
        modifyTVar' (guardEntries guard) (Map.insert token entry)
        wakeFor guard (minimum (leaseUntil : firstBeat : maybeToList deadline))
        pure entry

    asSync act = act `catch` (\(GuardSignal exc) -> throwIO exc)

    linkedFailed entry failure = do
      status <- readTVarIO (guardedStatus entry)
      throwIO (maybe failure snd (signalled status))

    unregister entry = do
      carrying <- uninterruptibleMask_ $ do
        carrying <- atomically $ do
          modifyTVar' (guardEntries guard) (Map.delete (guardedToken entry))
          stateTVar (guardedStatus entry) (\status -> (fold (couriers status), status {couriers = Nothing}))
        carrying <$ traverse_ killThread carrying
      -- A signal a courier had already sent lands here, inside the boundary, and is dropped. So
      -- is a linked failure that arrives before it.
      unless (null carrying) dropPending

    dropPending = tryJust stale (interruptible (pure ())) >>= either (const dropPending) pure
    stale exc
      | Just GuardSignal {} <- fromException exc = Just ()
      | otherwise = void (linkedFailure exc)

-- | Extend the batch that holds the job now. The extend's verdict signals its handler.
recheck :: (MonadMonotonicTime n, MonadSTM n) => HeartbeatGuard n job -> Int64 -> n ()
recheck guard jobId = do
  now <- getMonotonicTime
  atomically $ do
    entries <- readTVar (guardEntries guard)
    let holding = filter (any ((== jobId) . guardKey guard) . batchJobs . guardedBatch) (Map.elems entries)
    traverse_
      (\entry -> modifyTVar' (guardedStatus entry) (\status -> status {beatAt = min now (beatAt status), recheckAsked = True}))
      holding
    unless (null holding) (wakeFor guard now)

-- | Ask the handler to stop, from a courier thread. A second ask within one beat is dropped.
signal :: (MonadFork n, MonadSTM n) => HeartbeatGuard n job -> Time -> Guarded n job -> SomeException -> n ()
signal guard now entry exc = do
  fresh <- atomically $ stateTVar (guardedStatus entry) $ \status ->
    let due = maybe True (\(at, _) -> now >= addTime (configInterval (guardConfig guard)) at) (signalled status)
     in (due, if due then status {signalled = Just (now, exc)} else status)
  when fresh . void . forkIO $ do
    courier <- myThreadId
    claimed <- atomically $ stateTVar (guardedStatus entry) $ \status -> case couriers status of
      Nothing -> (False, status)
      Just carrying -> (True, status {couriers = Just (courier : carrying)})
    when claimed (throwTo (guardedHandler entry) (GuardSignal exc))
