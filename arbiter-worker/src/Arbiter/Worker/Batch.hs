{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Batch settlement, outcome reporting, and force-cancel finalization.
--
-- Each 'Effects' statement runs as one transaction or one hook.
module Arbiter.Worker.Batch
  ( -- * The pool's side
    Effects (..)
  , Report (..)
  , Failure
  , FailureKind (..)
  , FailureOutcome (..)
  , cancelsTree
  , Mode
  , Callbacks (..)

    -- * Running a batch
  , Handoff
  , newHandoff
  , runBatch
  ) where

import Arbiter.Core.Exceptions
  ( CommitUnanswered (..)
  , JobCancelBranchException (..)
  , JobCancelTreeException (..)
  , JobDeadLetterException (..)
  , JobDeadlineExceeded (..)
  , JobException (..)
  , JobForceCancelled (..)
  , JobGoneException (..)
  , JobReleaseException (..)
  , JobRetryException (..)
  , JobScopedFailure (..)
  , ParsingException (..)
  , displayEx
  , namedJobIds
  )
import Control.Concurrent.Class.MonadSTM
  ( MonadSTM
  , TVar
  , atomically
  , modifyTVar'
  , newTVarIO
  , readTVarIO
  , stateTVar
  )
import Control.Monad (unless, void, when)
import Control.Monad.Class.MonadFork (MonadFork)
import Control.Monad.Class.MonadThrow (Exception (..), MonadCatch (..), MonadMask (..), MonadThrow (..), SomeException)
import Control.Monad.Class.MonadTime.SI (MonadMonotonicTime, MonadTime (..), Time, UTCTime)
import Data.Bifunctor (first)
import Data.Foldable (asum, toList, traverse_)
import Data.Int (Int64)
import Data.IntMap.Strict (IntMap)
import Data.IntMap.Strict qualified as IntMap
import Data.List (partition, sortOn)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Map.Strict qualified as Map
import Data.Ord (Down (..))
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (NominalDiffTime)

import Arbiter.Worker.Heartbeat.Guard (Batch (..), HeartbeatGuard, guardBatch, guardKey, linkedFailure, trySync)
import Arbiter.Worker.Logger (LogLevel (..))

-- ---------------------------------------------------------------------------
-- The pool's side
-- ---------------------------------------------------------------------------

-- | A hook the lifecycle fires.
data Report job
  = -- | The job was claimed. The batch start time.
    Claimed job UTCTime
  | -- | The job was acked. Its start and end times.
    Succeeded job UTCTime UTCTime
  | -- | A handler failure, written as the outcome says.
    Failed job Text UTCTime UTCTime FailureOutcome
  | -- | A force-cancel or a tree cancel took the job, for the reason given.
    Cancelled job Text
  | -- | This worker can no longer act on the job.
    Unavailable job Text

-- | How a handler failure is written.
data FailureKind
  = -- | Retry with backoff, or move to the DLQ when attempts are exhausted.
    RetryFailure
  | -- | Retry after this delay in seconds, or move to the DLQ when attempts are exhausted.
    RetryAfterFailure NominalDiffTime
  | -- | Move to the DLQ now.
    PermanentFailure
  | -- | Delete the whole job tree from its root.
    TreeCancelFailure
  | -- | Delete the job's parent, or the job when it has none, with all descendants.
    BranchCancelFailure
  deriving stock (Eq, Show)

-- | A handler failure: its message and disposition.
type Failure = (Text, FailureKind)

-- | Where a failure write left the job. A tree cancel carries the ids it deleted.
data FailureOutcome
  = -- | Scheduled for retry after this backoff delay.
    Retrying NominalDiffTime
  | -- | Moved to the DLQ.
    DeadLettered
  | -- | Deleted by a tree or branch cancel.
    TreeCancelled [Int64]
  deriving stock (Eq, Show)

-- | Batch statements and hooks. Callbacks use the handler's context and join
-- its active transaction. Each statement effect is one transaction or one hook.
data Effects n ctx job kids stored = Effects
  { effectAmbient :: ctx
  -- ^ The context the batch runs in, outside the handler.
  , effectSpan :: ((n () -> n ()) -> n ()) -> n ()
  -- ^ Runs the batch under its consumer span, handing it the capture that runs
  -- the heartbeat hooks under that span.
  , effectAck :: ctx -> job -> Maybe stored -> n ()
  -- ^ Ack one job and store its result. Throws 'JobGoneException' for a job held elsewhere.
  , effectAckAll :: ctx -> [(job, Maybe stored)] -> n ([job], [job])
  -- ^ Ack in bulk. The jobs acked, and the jobs found held elsewhere.
  , effectFail :: ctx -> Failure -> job -> n (Either Text FailureOutcome)
  -- ^ Write one job's failure. 'Left' why no row was written.
  , effectFailAll :: ctx -> Failure -> [job] -> [job] -> n [(job, Either Text FailureOutcome)]
  -- ^ Write the failures of the jobs left unfinalized, and cancel the jobs held
  -- elsewhere when the failure cancels a tree, in one transaction.
  , effectDeleteCancelled :: ctx -> [job] -> n (Set Int64)
  -- ^ Delete the jobs a force-cancel flagged. The ids deleted.
  , effectRelease :: ctx -> Maybe NominalDiffTime -> [job] -> n (Set Int64)
  -- ^ Hand back the attempt the claim consumed, parking the jobs for the delay when
  -- there is one. The ids released.
  , effectSpawn :: ctx -> job -> kids -> n ()
  -- ^ Attach children to one job and settle it suspended, in one transaction.
  , effectReport :: ctx -> Report job -> n ()
  -- ^ Fire the hook for one report.
  , effectLog :: LogLevel -> [job] -> Text -> n ()
  -- ^ The pool log, with the jobs in context.
  }

-- | How the pool runs a batch's handler. It settles each job through the callbacks, in its
-- context at the call.
type Mode n ctx job kids stored = NonEmpty job -> Callbacks n ctx job kids stored -> n ()

-- | The settle operations a batch handler drives its jobs through.
data Callbacks n ctx job kids stored = Callbacks
  { callbackAck :: ctx -> job -> Maybe stored -> n ()
  -- ^ Ack one job and store its result.
  , callbackAckAll :: ctx -> [(job, Maybe stored)] -> n ()
  -- ^ Ack in bulk, storing each result.
  , callbackCommit :: ctx -> job -> ((forall x. n x -> n x) -> n ()) -> n ()
  -- ^ Run a transaction that acks one job, and settle the job when it commits. The
  -- transaction runs masked, and unmasks its body with the function it receives.
  , callbackFail :: ctx -> Failure -> job -> n ()
  -- ^ Write one job's failure.
  , callbackFailAll :: ctx -> Failure -> [job] -> n ()
  -- ^ Write the same failure for every job, in one transaction.
  , callbackRelease :: ctx -> Maybe NominalDiffTime -> job -> n ()
  -- ^ Release one job for reprocessing, after the delay when there is one.
  , callbackSpawn :: ctx -> job -> kids -> n ()
  -- ^ Attach children to one job and suspend it.
  }

-- ---------------------------------------------------------------------------
-- The handoff
-- ---------------------------------------------------------------------------

-- | Batch settlement progress.
data Progress n = Progress
  { progressHandled :: !(Set Int64)
  -- ^ Jobs whose outcome has been recorded.
  , progressUnowned :: !(Set Int64)
  -- ^ Jobs a batch ack found under another claim.
  , progressCancelled :: !(Set Int64)
  -- ^ Jobs a force-cancel accounted for.
  , progressClaimed :: !(Set Int64)
  -- ^ Jobs whose claim report fired.
  , progressReported :: !(Set Int64)
  -- ^ Jobs whose terminal report fired.
  , progressDeferred :: !(IntMap (n ()))
  -- ^ The hooks of each settle a signal can interrupt, later settles under higher keys.
  }

-- | Finalization state shared by the handler and the force-cancel finalizer, with
-- the batch's job key, claim time and start time.
data Handoff n job = Handoff
  { handoffKey :: job -> Int64
  , handoffClaimedAt :: Time
  , handoffStart :: UTCTime
  , handoffVar :: TVar n (Progress n)
  }

-- | A handoff keyed the way the guard keys its jobs, starting now. Takes the time read
-- before the claim statement.
newHandoff :: (MonadSTM n, MonadTime n) => HeartbeatGuard n job -> Time -> n (Handoff n job)
{-# SPECIALIZE newHandoff :: HeartbeatGuard IO job -> Time -> IO (Handoff IO job) #-}
newHandoff guard claimedAt = Handoff (guardKey guard) claimedAt <$> getCurrentTime <*> newTVarIO emptyProgress

-- | Initial settlement state.
emptyProgress :: Progress n
emptyProgress =
  Progress
    { progressHandled = mempty
    , progressUnowned = mempty
    , progressCancelled = mempty
    , progressClaimed = mempty
    , progressReported = mempty
    , progressDeferred = mempty
    }

readProgress :: (MonadSTM n) => Handoff n job -> n (Progress n)
readProgress = readTVarIO . handoffVar

alterProgress :: (MonadSTM n) => Handoff n job -> (Progress n -> Progress n) -> n ()
alterProgress handoff = atomically . modifyTVar' (handoffVar handoff)

onProgress :: (MonadSTM n) => Handoff n job -> (Progress n -> (a, Progress n)) -> n a
onProgress handoff = atomically . stateTVar (handoffVar handoff)

-- | Finalized jobs and jobs held under another claim.
data Settled job = Settled [job] [job]

finalized :: [job] -> Settled job
finalized jobs = Settled jobs []

-- | Record a finalization. Jobs owned by another claim also count as handled.
recorded :: Handoff n job -> Settled job -> Progress n -> Progress n
recorded handoff (Settled handled unowned) progress =
  progress
    { progressHandled = progressHandled progress <> ids handled <> gone
    , progressUnowned = progressUnowned progress <> gone
    }
  where
    gone = ids unowned
    ids = Set.fromList . map (handoffKey handoff)

record :: (MonadSTM n) => Handoff n job -> Settled job -> n ()
record handoff = alterProgress handoff . recorded handoff

-- | Whether a set of job ids names this job.
hasIdIn :: Handoff n job -> Set Int64 -> job -> Bool
hasIdIn handoff ids job = Set.member (handoffKey handoff job) ids

-- | Sort jobs by descending id for consistent row-lock ordering.
byIdDesc :: Handoff n job -> (job -> Bool) -> NonEmpty job -> [job]
byIdDesc handoff keep = sortOn (Down . handoffKey handoff) . filter keep . toList

-- | Jobs in the batch by membership in one of the recorded sets.
jobsBy :: (MonadSTM n) => Handoff n job -> (Progress n -> Set Int64) -> (Bool -> Bool) -> NonEmpty job -> n [job]
jobsBy handoff recordedSet member jobs = do
  progress <- readProgress handoff
  pure (byIdDesc handoff (member . hasIdIn handoff (recordedSet progress)) jobs)

-- | Jobs in the batch that have no recorded outcome.
pendingJobs :: (MonadSTM n) => Handoff n job -> NonEmpty job -> n [job]
pendingJobs handoff = jobsBy handoff progressHandled not

-- | Jobs found under another claim.
unownedJobs :: (MonadSTM n) => Handoff n job -> NonEmpty job -> n [job]
unownedJobs handoff = jobsBy handoff progressUnowned id

-- | Record force-cancelled jobs and return all recorded ids.
recordCancelled :: (MonadSTM n) => Handoff n job -> Set Int64 -> n (Set Int64)
recordCancelled handoff ids =
  onProgress handoff $ \progress ->
    let cancelled = progressCancelled progress <> ids
     in (cancelled, progress {progressCancelled = cancelled})

-- | Keep a settle's hooks for the batch's next report. Returns their key.
defer :: n () -> Progress n -> (Int, Progress n)
defer later progress = (key, progress {progressDeferred = IntMap.insert key later deferred})
  where
    deferred = progressDeferred progress
    key = maybe 0 (succ . fst) (IntMap.lookupMax deferred)

-- | Drop the hooks under a key.
dropDeferred :: (MonadSTM n) => Handoff n job -> Int -> n ()
dropDeferred handoff key =
  alterProgress handoff $ \progress -> progress {progressDeferred = IntMap.delete key (progressDeferred progress)}

-- | Run the hooks that a signal interrupted, the latest settle first. A nested settle then
-- reports what it found before the outer one runs again.
finishDeferred :: (MonadSTM n) => Handoff n job -> n ()
finishDeferred handoff =
  readProgress handoff >>= traverse_ finish . IntMap.toDescList . progressDeferred
  where
    finish (key, later) = later *> dropDeferred handoff key

-- ---------------------------------------------------------------------------
-- Running a batch
-- ---------------------------------------------------------------------------

-- | What every settle path works with: the effects, the context to run them in,
-- and the handoff. A callback rebuilds it with the handler's context.
data Run n ctx job kids stored = Run
  { runEffects :: Effects n ctx job kids stored
  , runContext :: ctx
  , runHandoff :: Handoff n job
  }

-- | The batch's run outside the handler.
ambientRun :: Effects n ctx job kids stored -> Handoff n job -> Run n ctx job kids stored
ambientRun effects handoff = Run {runEffects = effects, runContext = effectAmbient effects, runHandoff = handoff}

-- | Run the batch on the calling thread: the claim hooks, the handler under the
-- guard, the outcome report, and the force-cancel finalizer.
runBatch
  :: (MonadFork n, MonadMask n, MonadMonotonicTime n, MonadSTM n, MonadTime n)
  => Effects n ctx job kids stored
  -> HeartbeatGuard n job
  -> Mode n ctx job kids stored
  -> Handoff n job
  -> NonEmpty job
  -> n ()
{-# SPECIALIZE runBatch ::
  Effects IO ctx job kids stored
  -> HeartbeatGuard IO job
  -> Mode IO ctx job kids stored
  -> Handoff IO job
  -> NonEmpty job
  -> IO ()
  #-}
runBatch effects guard mode handoff jobs = do
  let startTime = handoffStart handoff
      run = ambientRun effects handoff
  -- The span covers the claim hooks, the outcome report and the force-cancel
  -- finalizer. The mask keeps the handler's result until its report starts.
  effectSpan effects $ \inherit -> mask $ \restore -> do
    finished <-
      try @_ @JobForceCancelled
        . trySync
        $ guardBatch
          guard
          Batch
            { batchJobs = jobs
            , batchPending = pendingJobs handoff jobs
            , batchClaimedAt = handoffClaimedAt handoff
            , batchStart = startTime
            , batchInherit = inherit
            }
        $ restore
        $ do
          traverse_ (reportClaimed run) jobs
          mode jobs (callbacks run jobs startTime)
    endTime <- getCurrentTime
    case finished of
      Right result -> untilUndisturbed run jobs (restore (reportBatchOutcome run jobs startTime endTime result))
      Left exc@(JobForceCancelled cancelledIds goneIds) -> do
        untilUndisturbed run jobs (finalizeForceCancelled run jobs cancelledIds goneIds)
        -- Rethrown as it came.
        throwIO exc

-- | Run a report that settles the batch, and run it again when the late failure of an async
-- that the handler linked interrupts it. A second run skips what the first settled.
untilUndisturbed :: (MonadCatch n) => Run n ctx job kids stored -> NonEmpty job -> n () -> n ()
untilUndisturbed run jobs settling =
  tryJust linkedFailure settling >>= either (\failure -> untilUndisturbed run jobs (logLate failure *> settling)) pure
  where
    logLate failure =
      logAt run Warning (toList jobs) ("A linked async failed after the handler ended: " <> displayEx failure)

-- ---------------------------------------------------------------------------
-- Settling
--
-- Settle: commit a statement, record what it accounted for, then fire its hooks.
-- Report: fire hooks only. Release: hand back the attempt. Finalize:
-- the force-cancel path.
-- ---------------------------------------------------------------------------

-- | An effect, in the run's context.
effect :: (Effects n ctx job kids stored -> ctx -> a) -> Run n ctx job kids stored -> a
effect field run = field (runEffects run) (runContext run)

report :: Run n ctx job kids stored -> Report job -> n ()
report = effect effectReport

logAt :: Run n ctx job kids stored -> LogLevel -> [job] -> Text -> n ()
logAt run = effectLog (runEffects run)

-- | Commit a settle, record it, then run its hooks. The mask covers the commit,
-- the record and the deferral, so a signal that interrupts the hooks leaves them
-- to the batch's next report, under the ambient context. The commit may lift the
-- mask for its own run. Settles can nest and run at the same time. Returns what the
-- commit did.
settleWith
  :: (MonadMask n, MonadSTM n)
  => Run n ctx job kids stored
  -> ((forall x. n x -> n x) -> n a)
  -> (a -> Settled job)
  -> (Run n ctx job kids stored -> a -> n ())
  -> n a
settleWith run commit accounts hooks = do
  (result, key) <- mask $ \restore -> do
    result <- commit restore
    let later = hooks (ambientRun (runEffects run) handoff) result
    (,) result <$> onProgress handoff (defer later . recorded handoff (accounts result))
  hooks run result
  result <$ dropDeferred handoff key
  where
    handoff = runHandoff run

-- | 'settleWith' for a set known before the commit.
settle
  :: (MonadMask n, MonadSTM n)
  => Run n ctx job kids stored -> Settled job -> n a -> (Run n ctx job kids stored -> a -> n ()) -> n a
settle run settled commit = settleWith run (\_ -> commit) (const settled)

-- | Settle a job by a transaction that runs the handler's code and acks the job. Only the
-- transaction's body is interruptible, so no signal lands between its commit and the record.
settleTransaction
  :: (MonadMask n, MonadSTM n, MonadTime n)
  => Run n ctx job kids stored -> UTCTime -> job -> ((forall x. n x -> n x) -> n ()) -> n ()
settleTransaction run startTime job transaction =
  settleWith run transaction (const (finalized [job])) $ \at () ->
    reportSuccess at startTime job

-- | Mark a job in one of the progress sets. Whether it was unmarked.
markOnce
  :: (MonadSTM n)
  => Handoff n job -> (Progress n -> Set Int64) -> (Set Int64 -> Progress n -> Progress n) -> job -> n Bool
markOnce handoff get put job = onProgress handoff $ \progress ->
  (not (Set.member key (get progress)), put (Set.insert key (get progress)) progress)
  where
    key = handoffKey handoff job

-- | Fire a job's claim report, once per batch. Left unmasked so the guard can
-- interrupt a blocked claim hook.
reportClaimed :: (MonadSTM n) => Run n ctx job kids stored -> job -> n ()
reportClaimed run job = do
  fresh <- markOnce handoff progressClaimed (\ids progress -> progress {progressClaimed = ids}) job
  when fresh (report run (Claimed job (handoffStart handoff)))
  where
    handoff = runHandoff run

-- | Fire a job's terminal report, once per batch, after its claim report. A batch
-- the guard refused, or interrupted before every claim hook ran, still pairs the
-- two. Marking and firing are one unit against a signal.
reportOnce :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> job -> n () -> n ()
reportOnce run job fire = mask_ $ do
  fresh <- markOnce (runHandoff run) progressReported (\ids progress -> progress {progressReported = ids}) job
  when fresh (reportClaimed run job *> fire)

reportSuccess :: (MonadMask n, MonadSTM n, MonadTime n) => Run n ctx job kids stored -> UTCTime -> job -> n ()
reportSuccess run startTime job = reportOnce run job (getCurrentTime >>= report run . Succeeded job startTime)

-- | Report a failure's write.
reportFailed
  :: (MonadMask n, MonadSTM n)
  => Run n ctx job kids stored -> Text -> UTCTime -> UTCTime -> job -> Either Text FailureOutcome -> n ()
reportFailed run msg startTime endTime job = traverse_ (reportOnce run job . report run . toReport)
  where
    toReport (TreeCancelled _) = Cancelled job msg
    toReport outcome = Failed job msg startTime endTime outcome

-- | The settle operations a batch handler drives its jobs through, each from the
-- handler's context at the call.
callbacks
  :: (MonadMask n, MonadSTM n, MonadTime n)
  => Run n ctx job kids stored -> NonEmpty job -> UTCTime -> Callbacks n ctx job kids stored
callbacks base jobs startTime =
  Callbacks
    { callbackAck = \ctx job stored -> unlessHandled "ack" job $ within ctx $ \run ->
        settle run (finalized [job]) (effect effectAck run job stored) $ \at () ->
          reportSuccess at startTime job
    , callbackAckAll = \ctx pairs -> within ctx $ \run -> dropHandled base fst pairs >>= ackJobs run startTime
    , callbackCommit = \ctx job transaction -> unlessHandled "commit" job $ within ctx $ \run ->
        settleTransaction run startTime job transaction
    , callbackFail = \ctx failure job -> unlessHandled "failure" job $ within ctx $ \run ->
        failJob run jobs startTime failure job
    , callbackFailAll = \ctx failure targets -> within ctx $ \run ->
        dropHandled base id targets >>= failJobsTogether run startTime failure
    , callbackRelease = \ctx delay job -> unlessHandled "release" job $ within ctx $ \run -> releaseJobs run delay [job]
    , callbackSpawn = \ctx job kids -> unlessHandled "spawn" job $ within ctx $ \run ->
        settle run (finalized [job]) (effect effectSpawn run job kids) $ \at () ->
          reportSuccess at startTime job
    }
  where
    within ctx body = body base {runContext = ctx}
    handledIds = progressHandled <$> readProgress (runHandoff base)
    unlessHandled label job act = do
      handled <- handledIds
      if hasIdIn (runHandoff base) handled job
        then logAt base Warning [job] ("Ignoring " <> label <> " on a job its handler already finalized")
        else act

-- | The items whose job the handler has not finalized. Logs the rest.
dropHandled :: (MonadSTM n) => Run n ctx job kids stored -> (a -> job) -> [a] -> n [a]
dropHandled run jobOf items = do
  handled <- progressHandled <$> readProgress (runHandoff run)
  let (ignored, fresh) = partition (hasIdIn (runHandoff run) handled . jobOf) items
  unless (null ignored) $
    logAt run Warning (map jobOf ignored) "Ignoring bulk settlement on jobs their handler already finalized"
  pure fresh

-- | Ack a bulk completion's fresh jobs in one statement. Only the commit knows which
-- jobs it acked and which had moved.
ackJobs
  :: (MonadMask n, MonadSTM n, MonadTime n) => Run n ctx job kids stored -> UTCTime -> [(job, Maybe stored)] -> n ()
ackJobs _ _ [] = pure ()
ackJobs run startTime fresh =
  void $
    settleWith run (\_ -> effect effectAckAll run fresh) (uncurry Settled) $
      \at (done, reclaimed) -> do
        traverse_ (reportSuccess at startTime) done
        unless (null reclaimed) $ do
          logAt at Info reclaimed ("Jobs " <> unownedReason <> " during bulk completion, skipped")
          void (settleGoneJobs at unownedReason reclaimed)

-- | Write one failure for every fresh job in one transaction, then report each.
failJobsTogether
  :: (MonadMask n, MonadSTM n, MonadTime n) => Run n ctx job kids stored -> UTCTime -> Failure -> [job] -> n ()
failJobsTogether _ _ _ [] = pure ()
failJobsTogether run startTime failure@(msg, _) fresh = do
  endTime <- getCurrentTime
  void $
    settle run (finalized fresh) (effect effectFailAll run failure fresh []) $ \at outcomes -> do
      traverse_ (uncurry (reportFailed at msg startTime endTime)) outcomes
      settleUnwritten at outcomes

-- | Write one job's failure and report it with the batch siblings a tree cancel deleted.
failJob
  :: (MonadMask n, MonadSTM n, MonadTime n)
  => Run n ctx job kids stored -> NonEmpty job -> UTCTime -> Failure -> job -> n ()
failJob run jobs startTime failure@(msg, _) job = do
  endTime <- getCurrentTime
  pending <- pendingJobs (runHandoff run) jobs
  let siblings outcome = cancelledSiblings (runHandoff run) pending [(job, outcome)]
  void $
    settleWith run (\_ -> effect effectFail run failure job) (finalized . (job :) . siblings) $
      \at outcome -> do
        reportFailed at msg startTime endTime job outcome
        reportCancelledSiblings at msg (siblings outcome)
        settleUnwritten at [(job, outcome)]

-- | The pending jobs that tree cancels deleted, other than the ones they failed.
cancelledSiblings :: Handoff n job -> [job] -> [(job, Either Text FailureOutcome)] -> [job]
cancelledSiblings handoff pending outcomes =
  filter (hasIdIn handoff (deleted `Set.difference` failed)) pending
  where
    deleted = Set.fromList (concat [ids | (_, Right (TreeCancelled ids)) <- outcomes])
    failed = Set.fromList (map (handoffKey handoff . fst) outcomes)

reportCancelledSiblings :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> Text -> [job] -> n ()
reportCancelledSiblings run msg = traverse_ (\sibling -> reportOnce run sibling (report run (Cancelled sibling msg)))

unownedReason :: Text
unownedReason = "no longer claimed by this worker"

interruptedSiblingWarning :: Text
interruptedSiblingWarning = "Releasing an interrupted batch sibling failed"

forceCancelledLog :: Text
forceCancelledLog = "Job(s) force-cancelled"

-- | The reason a force-cancelled job reports.
forceCancelledReason :: Text
forceCancelledReason = "force-cancelled"

-- | Delete the jobs a force-cancel flagged, report them, and hand back the attempt
-- the claim consumed for the batch siblings it interrupted.
finalizeForceCancelled
  :: (MonadMask n, MonadSTM n)
  => Run n ctx job kids stored
  -> NonEmpty job
  -> [Int64]
  -- ^ The jobs the cancel named.
  -> [Int64]
  -- ^ Jobs the same signal found unavailable. Reported without a release.
  -> n ()
finalizeForceCancelled run jobs cancelledIds goneIds = do
  finishDeferred handoff
  logAt run Info (toList jobs) forceCancelledLog
  pending <- pendingJobs handoff jobs
  -- The cancel can name a job the handler finalized after the cancel took effect.
  let settling = byIdDesc handoff (hasIdIn handoff (Set.fromList (cancelledIds <> map (handoffKey handoff) pending))) jobs
      goneSet = Set.fromList goneIds
      deletable = filter (not . hasIdIn handoff goneSet) settling
  deleted <- deleteCancelled run deletable
  cancelled <- recordCancelled handoff (deleted <> Set.fromList cancelledIds)
  let (gone, interrupted) = partition (hasIdIn handoff cancelled) settling
      (unavailable, siblings) = partition (hasIdIn handoff goneSet) interrupted
  unless (null unavailable) $ logAt run Info unavailable ("Job(s) " <> unownedReason <> ", skipping retry")
  reportGoneJobs run unownedReason (gone <> unavailable)
  releaseOrWarn run "Releasing a force-cancel batch sibling failed" Nothing siblings
  where
    handoff = runHandoff run

-- | Hand back the attempt the claim consumed for the jobs left unfinalized, in one
-- statement, and report whichever of them the release found under another claim.
-- A delay parks the jobs for that long.
releaseJobs :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> Maybe NominalDiffTime -> [job] -> n ()
releaseJobs _ _ [] = pure ()
releaseJobs run delay jobs =
  void $ settle run (finalized jobs) (effect effectRelease run delay jobs) $ \at released ->
    settleUnwritten at [(job, Left unownedReason) | job <- jobs, not (hasIdIn (runHandoff run) released job)]

-- | 'releaseJobs' on an unwinding path. A failure is logged as a warning.
releaseOrWarn
  :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> Text -> Maybe NominalDiffTime -> [job] -> n ()
releaseOrWarn run warning delay jobs = warnOn run jobs warning () (releaseJobs run delay jobs)

-- | Run an action, logging a warning and returning @fallback@ when it fails.
warnOn :: (MonadCatch n) => Run n ctx job kids stored -> [job] -> Text -> a -> n a -> n a
warnOn run jobs label fallback act =
  trySync act
    >>= either (\exception -> fallback <$ logAt run Warning jobs (label <> ": " <> displayEx exception)) pure

-- | Delete whichever of @jobs@ a force-cancel flagged, returning the ids deleted. A
-- failure is logged as a warning.
deleteCancelled :: (MonadCatch n) => Run n ctx job kids stored -> [job] -> n (Set Int64)
deleteCancelled run jobs =
  warnOn run jobs "Deleting force-cancelled jobs failed" mempty (effect effectDeleteCancelled run jobs)

-- | Settle the jobs a failure could not be written for, each under its own reason.
settleUnwritten :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> [(job, Either Text outcome)] -> n ()
settleUnwritten run pairs =
  traverse_ settleOne (Map.toList (Map.fromListWith (<>) [(reason, [job]) | (job, Left reason) <- pairs]))
  where
    settleOne (reason, jobs) = do
      cancelled <- settleGoneJobs run reason jobs
      let (forced, unavailable) = partition (hasIdIn (runHandoff run) cancelled) jobs
      unless (null forced) $ logAt run Info forced forceCancelledLog
      unless (null unavailable) $ logAt run Warning unavailable ("Job(s) " <> reason)

-- | Delete whichever of @jobs@ a force-cancel flagged and report them all, as one
-- settle. Returns the ids deleted.
settleGoneJobs :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> Text -> [job] -> n (Set Int64)
settleGoneJobs _ _ [] = pure mempty
settleGoneJobs run reason jobs =
  settleWith run (\_ -> deleteCancelled run jobs) (const (finalized jobs)) $ \at cancelled -> do
    void (recordCancelled (runHandoff at) cancelled)
    reportGoneJobs at reason jobs

-- | Report jobs this worker can no longer act on. A job a force-cancel deleted is
-- reported as cancelled. Each is recorded against the handoff.
reportGoneJobs :: (MonadMask n, MonadSTM n) => Run n ctx job kids stored -> Text -> [job] -> n ()
reportGoneJobs run reason jobs = do
  record handoff (finalized jobs)
  cancelled <- progressCancelled <$> readProgress handoff
  traverse_ (reportOne cancelled) jobs
  where
    handoff = runHandoff run
    reportOne cancelled job =
      reportOnce run job . report run $
        if hasIdIn handoff cancelled job then Cancelled job forceCancelledReason else Unavailable job reason

-- | Interpret a finished batch. Warn when the handler left jobs unfinalized. Skip
-- retry for gone or released jobs. Fail the rest.
reportBatchOutcome
  :: (MonadMask n, MonadSTM n)
  => Run n ctx job kids stored
  -> NonEmpty job
  -> UTCTime
  -> UTCTime
  -> Either SomeException ()
  -> n ()
reportBatchOutcome run jobs startTime endTime outcome = do
  finishDeferred handoff
  unhandled <- pendingJobs handoff jobs
  let splitNamed ids =
        let named = Set.fromList ids
            (theirs, siblings) = partition (hasIdIn handoff named) unhandled
         in (any (hasIdIn handoff named) jobs, theirs, siblings)
  case outcome of
    Right () ->
      unless (null unhandled) $
        logAt run Warning unhandled "Handler left jobs unfinalized, will reprocess"
    Left exc
      | Just (JobGoneException reason gone) <- fromException exc -> do
          logAt run Info (toList jobs) ("Job(s) " <> reason <> ", skipping retry" <> namedJobIds gone)
          -- An exception naming no job speaks for none of them. The remainder keeps
          -- its attempt.
          let (inBatch, jobsGone, siblings) = splitNamed gone
          void (settleGoneJobs run reason jobsGone)
          when inBatch $ releaseOrWarn run interruptedSiblingWarning Nothing siblings
      | Just (JobScopedFailure inner scoped) <- fromException exc -> do
          let (inBatch, theirs, _) = splitNamed scoped
              failure = classifyException (toException inner)
          if inBatch
            then do
              failJobs failure theirs
              pendingJobs handoff jobs >>= releaseOrWarn run interruptedSiblingWarning Nothing
            else failJobs failure unhandled
      | Just (JobReleaseException delay) <- fromException exc -> do
          -- Hand back the attempt the claim consumed for every job the handler
          -- left unfinalized.
          releaseOrWarn run "Handing back a released batch's attempt failed" delay unhandled
          logAt run Info (toList jobs) "Job(s) released, will be reprocessed"
      | otherwise -> do
          -- Fail the jobs the handler did not finalize, in a separate transaction.
          let failure@(reason, _) = classifyException exc
          when (null unhandled) $
            logAt run Warning (toList jobs) ("Handler stopped with its jobs already finalized: " <> reason)
          case fromException exc of
            Just (CommitUnanswered msg) -> failJobsWith (const (msg <> ", so the job may have completed")) failure unhandled
            Nothing -> failJobs failure unhandled
  where
    handoff = runHandoff run
    failJobs = failJobsWith id
    -- @unwritten@ gives the reason for a job whose failure found no row.
    failJobsWith unwritten failure@(reason, kind) targets = do
      -- A tree or branch cancel acts on the whole tree.
      unowned <- if cancelsTree kind then unownedJobs handoff jobs else pure []
      pending <- pendingJobs handoff jobs
      let siblings = cancelledSiblings handoff pending
      void
        $ settleWith
          run
          (\_ -> map (fmap (first unwritten)) <$> effect effectFailAll run failure targets unowned)
          (finalized . (targets <>) . siblings)
        $ \committed outcomes -> do
          traverse_ (reportOne committed reason) outcomes
          reportCancelledSiblings committed reason (siblings outcomes)
          settleUnwritten committed outcomes
    reportOne at reason (job, write) =
      warnOn at [job] "Reporting a job's failure failed" () (reportFailed at reason startTime endTime job write)

-- | Classify a handler exception into an error message and failure disposition.
classifyException :: SomeException -> Failure
classifyException exception
  | Just decision <- jobDecision exception = case decision of
      JobRetry (JobRetryException msg delay) -> (msg, maybe RetryFailure RetryAfterFailure delay)
      JobDeadLetter (JobDeadLetterException msg) -> (msg, PermanentFailure)
      JobCancelTree (JobCancelTreeException msg) -> (msg, TreeCancelFailure)
      JobCancelBranch (JobCancelBranchException msg) -> (msg, BranchCancelFailure)
  | Just (ParsingException msg) <- fromException exception = (msg, PermanentFailure)
  | Just (JobDeadlineExceeded msg) <- fromException exception = (msg, RetryFailure)
  | otherwise = (displayEx exception, RetryFailure)

-- | The decision an exception carries, thrown as a 'JobException' or as one of its members.
jobDecision :: SomeException -> Maybe JobException
jobDecision exception =
  asum
    [ fromException exception
    , JobRetry <$> fromException exception
    , JobDeadLetter <$> fromException exception
    , JobCancelTree <$> fromException exception
    , JobCancelBranch <$> fromException exception
    ]

-- | Whether a failure deletes a job tree or updates the job claim.
cancelsTree :: FailureKind -> Bool
cancelsTree kind = kind `elem` [TreeCancelFailure, BranchCancelFailure]
