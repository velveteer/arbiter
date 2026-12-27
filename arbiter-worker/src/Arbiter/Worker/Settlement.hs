{-# LANGUAGE OverloadedStrings #-}

-- | The pool's side of a batch's lifecycle: the statements and hooks
-- "Arbiter.Worker.Batch" drives, unlifted to IO.
module Arbiter.Worker.Settlement
  ( PoolEffects
  , PoolMode
  , poolEffects
  , poolMode
  , batchLog
  ) where

import Arbiter.Core.Backoff (maxRetryDelay)
import Arbiter.Core.Exceptions (throwJobGoneIds)
import Arbiter.Core.HighLevel (JobOperation)
import Arbiter.Core.HighLevel qualified as Arb
import Arbiter.Core.Job.Event.Internal qualified as Event
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types qualified as Job
import Arbiter.Core.JobResult
import Arbiter.Core.MonadArbiter (MonadArbiter (..), getSchema)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.Trace
  ( ConsumeShape (..)
  , ConsumeSpan
  , capturingContextIO
  , markSpanError
  , recordJobCancelled
  , recordJobFailure
  , resolveTracer
  , toConsumeShape
  , withConsumeSpan
  )
import Control.Monad (void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Aeson (Value)
import Data.Foldable (traverse_)
import Data.Int (Int64)
import Data.List (partition)
import Data.List.NonEmpty (NonEmpty (..))
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (UTCTime)
import UnliftIO (MonadUnliftIO, UnliftIO (..), askUnliftIO)

import Arbiter.Worker.Batch
import Arbiter.Worker.BatchCallbacks (BatchCallbacks (..))
import Arbiter.Worker.Config
import Arbiter.Worker.Heartbeat.Guard (reclaimedReason)
import Arbiter.Worker.Logger
import Arbiter.Worker.Logger.Internal (jobHook, poolLog, withJobContext)
import Arbiter.Worker.Results (evaluateJobResult, storeEncodedResult, storeEncodedResults, storeJobResult)

-- | Add a claimed batch to the pool log context.
batchLog :: WorkerConfig m payload -> NonEmpty (Job.JobRead payload) -> LogConfig
batchLog config = withJobContext (logConfig config)

-- | Per-batch statements and hooks. Callback statements join the handler's
-- transaction. Other statements use the pool context. Built per pool and
-- bound to jobs per batch.
type PoolEffects m payload =
  NonEmpty (Job.JobRead payload)
  -> Effects IO (UnliftIO m) (Job.JobRead payload) (NonEmpty (Job.JobWrite payload)) Value

poolEffects
  :: forall payload m
   . (JobOperation m payload)
  => WorkerConfig m payload
  -> Ops.JobStatements
  -> ConsumeSpan
  -> m (PoolEffects m payload)
poolEffects config statements consumeSpan = do
  schemaName <- getSchema
  unlift@(UnliftIO run) <- askUnliftIO
  pure $ \jobs@(firstJob :| _) ->
    let queue = Job.queueName firstJob
     in Effects
          { effectAmbient = unlift
          , effectSpan = \body -> run $ do
              tracer <- resolveTracer
              withConsumeSpan tracer consumeSpan jobs (capturingContextIO >>= liftIO . body)
          , effectAck = \(UnliftIO runIn) job stored ->
              runIn $ withDbTransaction $ do
                ackOrGone statements job
                storeEncodedResult job stored
          , effectAckAll = \(UnliftIO runIn) pairs ->
              runIn $ withDbTransaction $ do
                let jobsToAck = map fst pairs
                acked <- Set.fromList <$> Ops.ackJobsBatchWith (Ops.statementsAck statements) jobsToAck
                let ackedJob = (`Set.member` acked) . jobKey
                storeEncodedResults (filter (ackedJob . fst) pairs)
                pure (partition ackedJob jobsToAck)
          , effectFail = \(UnliftIO runIn) failure job ->
              runIn $ withDbTransaction $ handleJobFailure Ops.TakeLocks failure job
          , effectFailAll = \(UnliftIO runIn) failure unhandled unowned ->
              runIn $ withDbTransaction $ failAllLocked schemaName queue failure unhandled unowned
          , effectDeleteCancelled = \(UnliftIO runIn) gone ->
              runIn . fmap Set.fromList
                $ Ops.deleteCancelledJobs schemaName queue
                $ Ops.HeldBy (workerId config) gone
          , effectRelease = \(UnliftIO runIn) delay released ->
              runIn (Set.fromList . map Job.unJobId <$> maybe Arb.releaseJobsBatchAfterLease Arb.releaseJobsBatchAfter delay released)
          , effectSpawn = \(UnliftIO runIn) job kids ->
              runIn $ withDbTransaction $ do
                void $ Arb.spawnChildren job kids
                ackOrGone statements job
          , effectReport = \(UnliftIO runIn) -> runIn . report (batchSpanShape jobs)
          , effectLog = poolLog (logConfig config)
          }
  where
    hooks = observabilityHooks config
    hook = jobHook (logConfig config)
    report shape = \case
      Claimed job startTime -> hook job "onJobClaimed" $ Job.onJobClaimed hooks job Event.ClaimEvent {Event.claimStartedAt = startTime}
      Succeeded job startTime endTime ->
        hook job "onJobSuccess" $
          Job.onJobSuccess
            hooks
            job
            Event.SuccessEvent {Event.successStartedAt = startTime, Event.successFinishedAt = endTime}
      Failed job errorMsg startTime endTime outcome -> do
        fireFailure config shape job errorMsg startTime endTime
        case outcome of
          Retrying delay -> hook job "onJobRetry" $ Job.onJobRetry hooks job Event.RetryEvent {Event.retryDelay = delay}
          _ ->
            hook job "onJobFailedAndMovedToDLQ" $
              Job.onJobFailedAndMovedToDLQ hooks job Event.DeadLetterEvent {Event.deadLetterError = errorMsg}
      Cancelled job reason -> fireCancelled config job reason
      Unavailable job reason -> hook job "onJobUnavailable" $ Job.onJobUnavailable hooks job Event.UnavailableEvent {Event.unavailableReason = reason}

-- | How a pool runs a batch.
type PoolMode m payload = Mode IO (UnliftIO m) (Job.JobRead payload) (NonEmpty (Job.JobWrite payload)) Value

-- | How the pool runs a batch's handler, unlifted to IO.
poolMode
  :: forall payload m
   . ( EncodeJobResult (ResultOf m payload)
     , MonadArbiter m
     )
  => WorkerConfig m payload
  -> Ops.JobStatements
  -> m (PoolMode m payload)
poolMode config statements = do
  UnliftIO run <- askUnliftIO
  pure $ case handlerMode config of
    SingleJobMode handler ->
      SingleMode $ \job ->
        run $ withDbTransaction $ do
          handlerResult <- runHandlerWithConnection handler job
          ackOrGone statements job
          storeJobResult job handlerResult
    OutcomeMode handler ->
      BatchedMode $ \(job :| _) callbacks -> run (handler job >>= settleOutcome statements callbacks job)
    BatchedJobsMode _ handler ->
      BatchedMode $ \jobs callbacks -> run (handler jobs (batchCallbacks callbacks))

-- | Settle a job as its handler's outcome says.
settleOutcome
  :: (EncodeJobResult (ResultOf m payload), MonadArbiter m)
  => Ops.JobStatements
  -> Callbacks IO (UnliftIO m) (Job.JobRead payload) (NonEmpty (Job.JobWrite payload)) Value
  -> Job.JobRead payload
  -> Outcome m payload (ResultOf m payload)
  -> m ()
settleOutcome statements callbacks job = \case
  Done result -> ackWith settling job result
  Commit action -> do
    ctx@(UnliftIO run) <- askUnliftIO
    liftIO . callbackCommit callbacks ctx job . run . withDbTransaction $ do
      result <- action
      ackOrGone statements job
      storeJobResult job result
  Spawn children -> spawn settling job children
  Retry msg -> retry settling job msg
  RetryAfter delay msg -> retryAfter settling job delay msg
  DeadLetter msg -> deadLetter settling job msg
  CancelTree msg -> cancelTree settling job msg
  CancelBranch msg -> cancelBranch settling job msg
  ReleaseAfter delay -> releaseAfter settling job delay
  where
    settling = batchCallbacks callbacks

-- | The handler's callbacks over the batch's settle operations. Each captures the
-- handler's context at the call. A result is evaluated before its settle starts, where
-- it can fail the job and be interrupted.
batchCallbacks
  :: (EncodeJobResult result, MonadUnliftIO m)
  => Callbacks IO (UnliftIO m) (Job.JobRead payload) (NonEmpty (Job.JobWrite payload)) Value
  -> BatchCallbacks m payload result
batchCallbacks callbacks =
  BatchCallbacks
    { ack = ackAs Nothing
    , ackWith = \job result -> evaluateJobResult result >>= (`ackAs` job)
    , ackAll = \jobs -> here (\ctx -> callbackAckAll callbacks ctx (map (,Nothing) jobs))
    , ackAllWith = \pairs -> do
        evaluated <- traverse (traverse evaluateJobResult) pairs
        here (\ctx -> callbackAckAll callbacks ctx evaluated)
    , retry = failAs RetryFailure
    , retryAfter = \job delay -> failAs (RetryAfterFailure delay) job
    , deadLetter = failAs PermanentFailure
    , retryAll = failAllAs RetryFailure
    , deadLetterAll = failAllAs PermanentFailure
    , cancelBranch = failAs BranchCancelFailure
    , cancelTree = failAs TreeCancelFailure
    , releaseAfterLease = \job -> here (\ctx -> callbackRelease callbacks ctx Nothing job)
    , releaseAfter = \job delay -> here (\ctx -> callbackRelease callbacks ctx (Just delay) job)
    , spawn = \job children -> here (\ctx -> callbackSpawn callbacks ctx job children)
    }
  where
    here act = askUnliftIO >>= liftIO . act
    ackAs stored job = here (\ctx -> callbackAck callbacks ctx job stored)
    failAs kind job msg = here (\ctx -> callbackFail callbacks ctx (msg, kind) job)
    failAllAs kind jobs msg = here (\ctx -> callbackFailAll callbacks ctx (msg, kind) jobs)

-- | Ack a job inside the caller's transaction, throwing if its claim was lost mid-flight.
ackOrGone :: (MonadArbiter m) => Ops.JobStatements -> Job.JobRead payload -> m ()
ackOrGone statements job = do
  rowsAffected <- Ops.ackJobWith (Ops.statementsAck statements) job
  when (rowsAffected == 0) $
    throwJobGoneIds reclaimedReason [jobKey job]

-- | What the consumer span over this batch covers. A batch of one narrows it to
-- that job.
batchSpanShape :: NonEmpty (Job.JobRead payload) -> ConsumeShape
batchSpanShape = toConsumeShape . length

-- | Report a failed job to its hooks and to the consumer span it ran under. Only a
-- single-job span takes the error status.
fireFailure
  :: (JobOperation m payload)
  => WorkerConfig m payload
  -> ConsumeShape
  -- ^ What the span this job ran under covers.
  -> Job.JobRead payload
  -> Text
  -> UTCTime
  -> UTCTime
  -> m ()
fireFailure config shape job errorMsg startTime endTime = do
  recordJobFailure job errorMsg
  when (shape == PerJob) (markSpanError errorMsg)
  jobHook (logConfig config) job "onJobFailure" $
    Job.onJobFailure
      (observabilityHooks config)
      job
      Event.FailureEvent
        { Event.failureError = errorMsg
        , Event.failureStartedAt = startTime
        , Event.failureFinishedAt = endTime
        }

-- | Report a cancelled job.
fireCancelled
  :: (JobOperation m payload)
  => WorkerConfig m payload
  -> Job.JobRead payload
  -> Text
  -> m ()
fireCancelled config job errorMsg = do
  recordJobCancelled job errorMsg
  jobHook (logConfig config) job "onJobCancelled" $
    Job.onJobCancelled (observabilityHooks config) job Event.CancelEvent {Event.cancelReason = errorMsg}

-- | Fail @unhandled@ and cancel @unowned@ after one pass locks every row they touch.
-- A cancel's pass covers the whole tree.
failAllLocked
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Failure
  -> [Job.JobRead payload]
  -> [Job.JobRead payload]
  -> m [(Job.JobRead payload, Either Text FailureOutcome)]
failAllLocked schemaName queue failure@(_, kind) unhandled unowned = do
  held <-
    if cancelsTree kind
      then lockCancelTargets schemaName queue (map (cancelTarget kind) (unhandled <> unowned))
      else do
        Ops.lockJobsAndParents schemaName queue [(jobKey job, Job.unJobId <$> Job.parentId job) | job <- unhandled]
        Ops.lockJobTrees schemaName queue (map jobKey unhandled)
  outcomes <- traverse (\job -> (job,) <$> handleJobFailure (Ops.LocksHeld held) failure job) unhandled
  traverse_ (void . cancelJobFor kind) (filter (Ops.treeLocked held . cancelTarget kind) unowned)
  pure outcomes

-- | Take the advisory locks of the cancel targets and every ancestor above them, then
-- lock their complete trees.
lockCancelTargets :: (MonadArbiter m) => SchemaName -> TableName -> [Int64] -> m Ops.TreesLocked
lockCancelTargets schemaName queue targets = do
  Ops.lockJobAncestors schemaName queue targets
  Ops.lockJobTreesFromRoot schemaName queue targets

-- | The job's id as the statements take it.
jobKey :: Job.JobRead payload -> Int64
jobKey = Job.unJobId . Job.primaryKey

-- | The job's parent, or the job when it has none.
branchRoot :: Job.JobRead payload -> Int64
branchRoot job = maybe (jobKey job) Job.unJobId (Job.parentId job)

-- | The job a tree or branch cancel deletes from.
cancelTarget :: FailureKind -> Job.JobRead payload -> Int64
cancelTarget = \case
  BranchCancelFailure -> branchRoot
  _ -> jobKey

-- | Delete what a tree or branch cancel names, returning the ids deleted.
cancelJobFor
  :: (MonadArbiter m)
  => FailureKind
  -> Job.JobRead payload
  -> m [Int64]
cancelJobFor kind job = do
  schemaName <- getSchema
  case kind of
    BranchCancelFailure ->
      Ops.cancelJobCascade schemaName (Job.queueName job) (branchRoot job)
    _ -> Ops.cancelJobTree schemaName (Job.queueName job) (jobKey job)

-- | Write a single job's failure (retry or move to DLQ), for the caller to report
-- once it commits. 'Left' why the write found no row.
handleJobFailure
  :: forall payload m
   . (MonadArbiter m)
  => Ops.TreeLocks
  -- ^ Whether the caller already holds the parent and tree locks.
  -> Failure
  -- ^ The handler exception, classified once for the whole batch.
  -> Job.JobRead payload
  -> m (Either Text FailureOutcome)
handleJobFailure locks (errorMsg, failureKind) job
  -- A batch sibling's cancel takes out the whole tree. Zero rows still means gone.
  | cancelsTree failureKind = do
      schemaName <- getSchema
      held <- case locks of
        Ops.LocksHeld held -> pure held
        Ops.TakeLocks -> lockCancelTargets schemaName (Job.queueName job) [target]
      Right . TreeCancelled
        <$> if Ops.treeLocked held target then cancelJobFor failureKind job else pure []
  | failureKind == PermanentFailure || Job.attempts job >= Job.jobMaxAttempts job = do
      schemaName <- getSchema
      wrote "no longer available for the dead-letter queue" DeadLettered
        <$> Ops.moveToDLQ locks schemaName (Job.queueName job) errorMsg job
  | otherwise = do
      delay <- case failureKind of
        RetryAfterFailure after -> pure (min maxRetryDelay after)
        _ -> liftIO (Job.jobRetryDelay job)
      wrote "no longer available for retry" (Retrying delay)
        <$> whenHeld 0 (Arb.retryJobAfter delay errorMsg job)
  where
    target = cancelTarget failureKind job
    whenHeld :: forall a. a -> m a -> m a
    whenHeld none act = case locks of
      Ops.LocksHeld held | not (Ops.treeLocked held (jobKey job)) -> pure none
      _ -> act
    -- Nothing written means the job went elsewhere.
    wrote reason outcome rowsAffected
      | rowsAffected == 0 = Left reason
      | otherwise = Right outcome
