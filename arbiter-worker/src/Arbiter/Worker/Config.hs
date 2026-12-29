{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Configuration types for the arbiter worker pool.
module Arbiter.Worker.Config
  ( -- * Worker configuration
    WorkerConfig
      ( workerCount
      , handlerMode
      , pollInterval
      , visibilityTimeout
      , jobHeartbeatInterval
      , maxJobDuration
      , workerHeartbeatInterval
      , observabilityHooks
      , livenessFile
      , gracefulShutdownTimeout
      , logConfig
      , workerHost
      , workerMetadata
      , workerStaleThreshold
      , cronEnabled
      )
  , workerId
  , transactionalWorkerConfig
  , workerConfig
  , OutcomeHandler
  , Outcome (..)
  , done
  , hoistOutcome
  , batchedWorkerConfig
  , withHooks
  , HandlerMode (..)
  , handlerBatchSize
  , MaintenanceOp (..)
  , maintenanceOpName
  , ResultOf
  , WorkerConfigException (..)
  , WorkerPoolCrashed (..)
  , validateWorkerConfig

    -- * Maintenance configuration
  , MaintenanceConfig
    ( maintenanceInterval
    , maintenanceSparseInterval
    , maintenanceBucketIdle
    , maintenanceTimeout
    , onMaintenance
    )
  , defaultMaintenanceConfig
  , withMaintenanceReport
  , validateMaintenanceConfig

    -- * Batch callbacks
  , BatchCallbacks
    ( ack
    , ackWith
    , ackAll
    , ackAllWith
    , retry
    , retryAfter
    , deadLetter
    , retryAll
    , deadLetterAll
    , cancelBranch
    , cancelTree
    , releaseAfterLease
    , releaseAfter
    , spawn
    )
  , hoistBatchCallbacks

    -- * Worker state
  , WorkerState (..)
  , shutdownWorkerPool
  , getWorkerState
  , getListenerReady
  , readEffectiveState

    -- * Internal

    -- | Pool runtime access for the arbiter packages. Not covered by the PVP.
    -- Use 'writePause' to change the pause flag. A direct write to 'pauseVar'
    -- bypasses the epoch guard.
  , writePause
  , writePauseIfCurrent
  , workerStateVar
  , pauseVar
  , pauseEpoch
  , heartbeatSignal
  , pulseHeartbeat
  , listenerReadyVar
  , resetRuntime
  ) where

import Arbiter.Core.Job.Types (JobRead, JobWrite, ObservabilityHooks, andThen, defaultObservabilityHooks)
import Arbiter.Core.MonadArbiter (MonadArbiter, ResultOf)
import Arbiter.Core.Operations (singleJobBatchSize)
import Control.Exception (Exception, SomeException)
import Control.Monad (void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson (Value)
import Data.Bifunctor (first)
import Data.Foldable (toList)
import Data.Int (Int64)
import Data.List.NonEmpty (NonEmpty ((:|)))
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime)
import Data.UUID (UUID, toString)
import Data.UUID.V4 qualified as UUID
import Data.Word (Word64)
import Network.HostName (getHostName)
import System.Directory (getTemporaryDirectory)
import UnliftIO (MonadUnliftIO)
import UnliftIO.STM (TMVar, TVar, newEmptyTMVarIO, newTVarIO)
import UnliftIO.STM qualified as STM

import Arbiter.Worker.BatchCallbacks (BatchCallbacks (..), hoistBatchCallbacks)
import Arbiter.Worker.Logger (LogConfig, defaultLogConfig)
import Arbiter.Worker.WorkerState (WorkerState (..))

-- | Which reaper op a maintenance report came from.
data MaintenanceOp
  = -- | Refresh the group summary rows.
    RefreshGroups
  | -- | Delete the rows of unpaused workers whose heartbeat is stale.
    SweepStaleWorkers
  | -- | Move exhausted jobs to the DLQ. The count includes the descendants a rollup
    -- takes with it.
    SweepExhaustedJobs
  | -- | Delete force-cancelled jobs whose lease has lapsed.
    SweepCancelledJobs
  | -- | Delete idle rate-limit buckets that are full and whose key has no live job.
    PruneRateLimitBuckets
  | -- | Rebuild the concurrency counts after a crash truncated them.
    ReconcileConcurrencyStale
  | -- | Recount the concurrency keys, then delete the unused ones.
    ReconcilePruneConcurrency
  | -- | Delete expired archived jobs.
    PurgeArchives
  | -- | Delete DLQ jobs older than their queue's DLQ retention.
    PurgeDLQ
  | -- | Delete the dedup windows that have ended.
    PurgeDedupWindows
  deriving stock (Bounded, Enum, Eq, Ord, Show)

-- | The op's stable name, used to coordinate replicas and to label its metrics.
maintenanceOpName :: MaintenanceOp -> Text
maintenanceOpName operation = case operation of
  RefreshGroups -> "refresh-all-groups"
  SweepStaleWorkers -> "sweep-stale-workers"
  SweepExhaustedJobs -> "sweep-exhausted-jobs"
  SweepCancelledJobs -> "sweep-cancelled-jobs"
  PruneRateLimitBuckets -> "prune-rate-limit-buckets"
  ReconcileConcurrencyStale -> "reconcile-concurrency-stale"
  ReconcilePruneConcurrency -> "reconcile-prune-concurrency"
  PurgeArchives -> "purge-archives"
  PurgeDLQ -> "purge-dlq"
  PurgeDedupWindows -> "purge-dedup-windows"

-- | Invalid worker configuration detected before a pool starts.
newtype WorkerConfigException = WorkerConfigException Text
  deriving stock (Eq, Show)
  deriving anyclass (Exception)

-- | A pool thread or the reaper died with this exception. Every pool it ran with drained
-- and shut down before it was rethrown. Synchronous even when the cause is asynchronous, such as a
-- 'Control.Exception.StackOverflow' raised in a handler. The failure of an async that a
-- handler linked fails only its job, if the async ends with the handler. So does an
-- 'Control.Concurrent.Async.AsyncCancelled' that the handler throws.
newtype WorkerPoolCrashed = WorkerPoolCrashed SomeException
  deriving stock (Show)
  deriving anyclass (Exception)

-- | Mutable state owned by one worker pool. The config constructors allocate it.
data WorkerRuntime = WorkerRuntime
  { runtimeStateVar :: TVar WorkerState
  , runtimePauseVar :: TVar Bool
  , runtimePauseEpoch :: TVar Word64
  , runtimeHeartbeatSignal :: TMVar ()
  , runtimeListenerReadyVar :: TVar Bool
  }

-- | Configuration for a worker pool.
data WorkerConfig m payload = WorkerConfig
  { workerCount :: Int
  -- ^ Number of concurrent worker threads.
  , handlerMode :: HandlerMode m payload
  -- ^ Job handler and claiming strategy. Set by the config constructors.
  , pollInterval :: NominalDiffTime
  -- ^ Longest wait in seconds between dispatcher polls. A NOTIFY or a freed
  -- worker wakes the dispatcher sooner. After a claim comes back empty while the
  -- queue holds claimable work, the next poll comes after 50 ms, doubling up to
  -- this interval. Default: @5@.
  , visibilityTimeout :: NominalDiffTime
  -- ^ The lease length: seconds a claim holds its job before another worker can claim it.
  -- Must be greater than 'jobHeartbeatInterval'. Default: @60@.
  , jobHeartbeatInterval :: NominalDiffTime
  -- ^ Interval in seconds for extending a job's lease during processing.
  -- Must be less than 'visibilityTimeout'. Default: @30@.
  , maxJobDuration :: Maybe NominalDiffTime
  -- ^ Interrupt a batch whose claim hooks and handler run longer than this many seconds.
  -- Its unfinalized jobs fail for retry. A commit in progress finishes first, within 30
  -- seconds. 'Nothing' sets no bound. Default: @Nothing@.
  , workerHeartbeatInterval :: NominalDiffTime
  -- ^ Minimum gap in seconds between beats. A beat bumps the worker registry heartbeat,
  -- touches the optional liveness file, and reconciles pause state from the DB.
  -- Unless the pool is paused, a beat also waits for a dispatcher claim attempt or a
  -- lease extend. Keep it well below 'workerStaleThreshold'. Default: @10@.
  , observabilityHooks :: ObservabilityHooks m payload
  -- ^ Callbacks for metrics or tracing.
  -- Default: 'Arbiter.Core.Job.Types.defaultObservabilityHooks'.
  , workerRuntime :: WorkerRuntime
  , livenessFile :: Maybe FilePath
  -- ^ When set, each beat touches this file, for a file-based liveness probe.
  -- See 'workerHeartbeatInterval' for when a beat occurs.
  -- Default: @arbiter-worker-\<uuid\>@ in the system temporary directory, with the
  -- pool's 'workerId'.
  , gracefulShutdownTimeout :: Maybe NominalDiffTime
  -- ^ Seconds a graceful shutdown waits on in-flight jobs before force-exiting.
  -- 'Nothing' waits indefinitely. Default: @Just 30@.
  , logConfig :: LogConfig
  -- ^ Structured JSON log destination, level, and additional context.
  -- Default: @Info@ to stdout. A run adds a @worker_id@ context pair.
  , configWorkerId :: UUID
  , workerHost :: Maybe Text
  -- ^ Hostname recorded in the worker registry. Default: this machine's hostname.
  , workerMetadata :: Maybe Value
  -- ^ Arbitrary JSONB metadata for the worker registry row (image tag,
  -- git SHA, deploy id, etc.). Default: @Nothing@.
  , workerStaleThreshold :: NominalDiffTime
  -- ^ The reaper's stale-worker sweep removes this worker's row when its heartbeat
  -- is older than this many seconds. A paused worker keeps its row. Keep it well above
  -- 'workerHeartbeatInterval', 'pollInterval' and 'jobHeartbeatInterval'. Default: @300@
  -- (5 minutes).
  , cronEnabled :: Bool
  -- ^ Whether this pool fires its queue's cron schedules and "run now" requests. The pool
  -- runs the jobs of a schedule either way. A queue whose pools all turn it off fires no
  -- schedule. Default: @True@.
  }

-- | Job claim and handler mode. Set by the config constructors.
data HandlerMode m payload
  = -- | One job per handler call, no worker transaction. The returned 'Outcome' settles
    -- the job.
    OutcomeMode (OutcomeHandler m payload)
  | -- | Batched callback mode: claim batches of up to N jobs and hand each batch to
    -- the handler with a 'BatchCallbacks' record to finalize each job. No worker
    -- transaction. A batch is one group, or ungrouped jobs.
    BatchedJobsMode
      Int
      -- ^ N, the maximum jobs in a batch.
      (NonEmpty (JobRead payload) -> BatchCallbacks m payload (ResultOf m payload) -> m ())

-- | The maximum jobs in a batch. A batch is one group, or ungrouped jobs.
handlerBatchSize :: WorkerConfig m payload -> Int
handlerBatchSize config = case handlerMode config of
  OutcomeMode _ -> singleJobBatchSize
  BatchedJobsMode batchSize _ -> batchSize

-- | Validate all invariants required for safe worker execution. Return all
-- violations.
validateWorkerConfig :: WorkerConfig m payload -> Either Text ()
validateWorkerConfig config =
  let Validation result = fieldInvariants config *> crossFieldInvariants config
   in first (T.intercalate "; " . toList) result

-- | Rebuilds the config with every field checked or waived. A field added
-- to 'WorkerConfig' is a type error here until it is classified.
fieldInvariants :: WorkerConfig m payload -> Validation (WorkerConfig m payload)
fieldInvariants config =
  WorkerConfig
    <$> positive "workerCount" (workerCount config)
    <*> (handlerMode config <$ positive "handler batch size" (handlerBatchSize config))
    <*> positive "pollInterval" (pollInterval config)
    <*> positive "visibilityTimeout" (visibilityTimeout config)
    <*> positive "jobHeartbeatInterval" (jobHeartbeatInterval config)
    <*> traverse (positive "maxJobDuration") (maxJobDuration config)
    <*> positive "workerHeartbeatInterval" (workerHeartbeatInterval config)
    <*> waived (observabilityHooks config)
    <*> waived (workerRuntime config)
    <*> waived (livenessFile config)
    <*> traverse (nonNegative "gracefulShutdownTimeout") (gracefulShutdownTimeout config)
    <*> waived (logConfig config)
    <*> waived (configWorkerId config)
    <*> waived (workerHost config)
    <*> waived (workerMetadata config)
    <*> positive "workerStaleThreshold" (workerStaleThreshold config)
    <*> waived (cronEnabled config)

-- | Invariants spanning more than one field.
crossFieldInvariants :: WorkerConfig m payload -> Validation ()
crossFieldInvariants config =
  require
    (jobHeartbeatInterval config < visibilityTimeout config)
    "jobHeartbeatInterval must be less than visibilityTimeout"
    *> require
      (workerHeartbeatInterval config < workerStaleThreshold config)
      "workerHeartbeatInterval must be less than workerStaleThreshold"

newtype Validation a = Validation (Either (NonEmpty Text) a)
  deriving newtype (Functor)

instance Applicative Validation where
  pure = Validation . Right
  Validation (Left left) <*> Validation (Left right) = Validation (Left (left <> right))
  Validation apply <*> Validation value = Validation (apply <*> value)

-- | A field carrying no invariant of its own.
waived :: a -> Validation a
waived = pure

-- | Reject a non-positive field, passing it through unchanged.
positive :: (Num a, Ord a) => Text -> a -> Validation a
positive label value = value <$ require (value > 0) (label <> " must be greater than zero")

-- | Reject a negative field and return a valid field unchanged. Zero disables
-- the applicable wait.
nonNegative :: (Num a, Ord a) => Text -> a -> Validation a
nonNegative label value = value <$ require (value >= 0) (label <> " must not be negative")

require :: Bool -> Text -> Validation ()
require condition message = Validation (if condition then Right () else Left (message :| []))

-- | A wrapper over 'workerConfig' that returns 'Commit' with the whole handler:
--
-- @
-- transactionalWorkerConfig workers handler = workerConfig workers (pure . Commit . handler)
-- @
--
-- The transaction stays open while the handler runs. Return to ack, throw to roll back and
-- settle as in "Arbiter.Core.Exceptions". Run your own SQL through the backend's @withConn@.
transactionalWorkerConfig
  :: (MonadArbiter n, MonadIO m)
  => Int
  -- ^ Worker count
  -> (JobRead payload -> n (ResultOf n payload))
  -- ^ Handler returning the result type @payload@'s registry entry declares
  -> m (WorkerConfig n payload)
transactionalWorkerConfig workerCnt handler =
  workerConfig workerCnt (pure . Commit . handler)

-- | Create a t'WorkerConfig' for batched job processing, no worker transaction.
-- The handler receives the batch and a 'BatchCallbacks' record to finalize each
-- job. To store a result per job, ack with 'ackWith' or 'ackAllWith'.
batchedWorkerConfig
  :: (MonadArbiter n, MonadIO m)
  => Int
  -- ^ Worker count
  -> Int
  -- ^ Batch size: max jobs per batch. A batch is one group, or ungrouped jobs.
  -> (NonEmpty (JobRead payload) -> BatchCallbacks n payload (ResultOf n payload) -> n ())
  -- ^ Batch handler
  -> m (WorkerConfig n payload)
batchedWorkerConfig workerCnt batchSize handler =
  mkDefaultConfig workerCnt (BatchedJobsMode batchSize handler)

-- | A 'workerConfig' handler for @payload@'s queue.
type OutcomeHandler m payload = JobRead payload -> m (Outcome m payload (ResultOf m payload))

-- | How a job ends, returned by a 'workerConfig' handler.
data Outcome m payload result
  = -- | Ack the job and store its result for the parent rollup or the archive entry.
    Done result
  | -- | 'Done' with the result of an action that runs in the ack's transaction. When the
    -- action throws, or another worker holds the job, its writes roll back. Run your own SQL
    -- through the backend's @withConn@. A write on any other connection commits apart from
    -- the ack.
    Commit (m result)
  | -- | Insert children under the job and suspend it, in one transaction. The job runs again
    -- when no child is left in the main queue.
    Spawn (NonEmpty (JobWrite payload))
  | -- | Retry with the job's backoff, or move to the DLQ when no attempts are left.
    Retry Text
  | -- | 'Retry' after this delay in seconds, at most one year, in place of the backoff.
    RetryAfter NominalDiffTime Text
  | -- | Move to the DLQ now.
    DeadLetter Text
  | -- | Delete the job's whole tree from its root, for this reason.
    CancelTree Text
  | -- | Delete the job's parent with all its descendants, for this reason. Without a parent,
    -- delete the job with its descendants.
    CancelBranch Text
  | -- | Give the job back without using its attempt. It runs again after this delay in
    -- seconds, at most one year. With no failed attempt, the job does not hold its group while it waits.
    -- 'RetryAfter' holds the group.
    ReleaseAfter NominalDiffTime
  deriving stock (Functor)

-- | 'Done' on a queue that stores no result.
done :: Outcome m payload ()
done = Done ()

-- | Change the monad of an outcome's 'Commit' action through a natural transformation. It
-- must keep the worker's connection, as in 'hoistBatchCallbacks'.
hoistOutcome :: (forall a. m a -> n a) -> Outcome m payload result -> Outcome n payload result
hoistOutcome nat = \case
  Done result -> Done result
  Commit action -> Commit (nat action)
  Spawn children -> Spawn children
  Retry msg -> Retry msg
  RetryAfter delay msg -> RetryAfter delay msg
  DeadLetter msg -> DeadLetter msg
  CancelTree msg -> CancelTree msg
  CancelBranch msg -> CancelBranch msg
  ReleaseAfter delay -> ReleaseAfter delay

-- | Create a t'WorkerConfig' that runs one job per handler call, no worker transaction.
-- The returned 'Outcome' settles the job. A throw settles it too, as in
-- "Arbiter.Core.Exceptions". The ack commits after the handler returns, apart from the
-- handler's own transactions. Return 'Commit' for the writes that must commit with it.
workerConfig
  :: (MonadArbiter n, MonadIO m)
  => Int
  -- ^ Worker count
  -> OutcomeHandler n payload
  -- ^ Job handler
  -> m (WorkerConfig n payload)
workerConfig workerCnt handler =
  mkDefaultConfig workerCnt (OutcomeMode handler)

-- | Transform a pool's observability hooks.
withHooks
  :: (ObservabilityHooks m payload -> ObservabilityHooks m payload)
  -> WorkerConfig m payload
  -> WorkerConfig m payload
withHooks rework cfg = cfg {observabilityHooks = rework (observabilityHooks cfg)}

-- | Maintenance settings for a run's reaper ('Arbiter.Worker.withMaintenance'), one
-- 'Arbiter.Worker.runMaintenancePass', or the REST maintenance endpoint. Each operation
-- runs at most once per window across every caller and replica on the schema. When
-- callers set different windows, the shortest wins.
data MaintenanceConfig m = MaintenanceConfig
  { maintenanceInterval :: NominalDiffTime
  -- ^ Seconds between a run's reaper passes, and the gap between runs of each
  -- ordinary operation. Zero runs them on every pass, outside a run only.
  -- Default: @300@.
  , maintenanceSparseInterval :: NominalDiffTime
  -- ^ Gap in seconds between runs of 'PruneRateLimitBuckets' and
  -- 'ReconcilePruneConcurrency'. Default: @3600@.
  , maintenanceBucketIdle :: NominalDiffTime
  -- ^ Idle age in seconds at which a pass prunes a full rate-limit bucket whose key has
  -- no live job. Default: @300@.
  , maintenanceTimeout :: NominalDiffTime
  -- ^ Abort any single maintenance statement that runs longer than this many
  -- seconds. Default: @300@.
  , onMaintenance :: MaintenanceOp -> Int64 -> m ()
  -- ^ Called after an operation this caller won the gate for, with the rows it
  -- touched. Default: no-op.
  }

-- | The default maintenance settings.
defaultMaintenanceConfig :: (Applicative m) => MaintenanceConfig m
defaultMaintenanceConfig =
  MaintenanceConfig
    { maintenanceInterval = defaultReaperInterval
    , maintenanceSparseInterval = defaultMaintenanceSparseInterval
    , maintenanceBucketIdle = defaultMaintenanceBucketIdle
    , maintenanceTimeout = defaultMaintenanceTimeout
    , onMaintenance = \_ _ -> pure ()
    }

-- | Run @report@ before the config's own maintenance callback. Each runs even when the other fails.
withMaintenanceReport
  :: (MonadUnliftIO m)
  => (MaintenanceOp -> Int64 -> m ())
  -> MaintenanceConfig m
  -> MaintenanceConfig m
withMaintenanceReport report cfg =
  cfg {onMaintenance = \operation count -> report operation count `andThen` onMaintenance cfg operation count}

-- | Check that every window and the timeout are positive, as a run's reaper needs.
-- Return all violations.
validateMaintenanceConfig :: MaintenanceConfig m -> Either Text ()
validateMaintenanceConfig config =
  let Validation result =
        positive "maintenanceInterval" (maintenanceInterval config)
          *> positive "maintenanceSparseInterval" (maintenanceSparseInterval config)
          *> positive "maintenanceBucketIdle" (maintenanceBucketIdle config)
          *> positive "maintenanceTimeout" (maintenanceTimeout config)
   in first (T.intercalate "; " . toList) (void result)

-- | Gap between polls when no notification arrives.
defaultPollInterval :: NominalDiffTime
defaultPollInterval = 5

-- | Time a claimed job stays invisible to other workers.
defaultVisibilityTimeout :: NominalDiffTime
defaultVisibilityTimeout = 60

-- | Gap between job lease renewals.
defaultJobHeartbeatInterval :: NominalDiffTime
defaultJobHeartbeatInterval = 30

-- | Gap between worker registry heartbeats.
defaultWorkerHeartbeatInterval :: NominalDiffTime
defaultWorkerHeartbeatInterval = 10

-- | Time in-flight jobs get to finish at shutdown.
defaultGracefulShutdownTimeout :: NominalDiffTime
defaultGracefulShutdownTimeout = 30

-- | Gap between reaper passes.
defaultReaperInterval :: NominalDiffTime
defaultReaperInterval = 300

-- | Age after which a silent worker counts as stale.
defaultWorkerStaleThreshold :: NominalDiffTime
defaultWorkerStaleThreshold = 300

-- | Gap the bucket prune and the concurrency reconcile-and-prune keep.
defaultMaintenanceSparseInterval :: NominalDiffTime
defaultMaintenanceSparseInterval = 3600

-- | Age after which an idle rate-limit bucket is pruned.
defaultMaintenanceBucketIdle :: NominalDiffTime
defaultMaintenanceBucketIdle = 300

-- | Statement timeout for one maintenance operation.
defaultMaintenanceTimeout :: NominalDiffTime
defaultMaintenanceTimeout = 300

-- | Internal helper to create a config with the given handler mode.
mkDefaultConfig
  :: (Applicative n, MonadIO m)
  => Int
  -> HandlerMode n payload
  -> m (WorkerConfig n payload)
mkDefaultConfig workerCnt mode = do
  heartbeatTMVar <- newEmptyTMVarIO
  stateTVar <- newTVarIO Running
  pauseTVar <- newTVarIO False
  pauseEpochTVar <- newTVarIO 0
  listenerReadyTVar <- newTVarIO False
  uuid <- liftIO UUID.nextRandom
  tmpDir <- liftIO getTemporaryDirectory
  host <- liftIO getHostName
  let livenessPath = tmpDir <> "/arbiter-worker-" <> toString uuid
  pure
    WorkerConfig
      { workerCount = workerCnt
      , handlerMode = mode
      , pollInterval = defaultPollInterval
      , visibilityTimeout = defaultVisibilityTimeout
      , jobHeartbeatInterval = defaultJobHeartbeatInterval
      , maxJobDuration = Nothing
      , workerHeartbeatInterval = defaultWorkerHeartbeatInterval
      , observabilityHooks = defaultObservabilityHooks
      , workerRuntime =
          WorkerRuntime
            { runtimeStateVar = stateTVar
            , runtimePauseVar = pauseTVar
            , runtimePauseEpoch = pauseEpochTVar
            , runtimeHeartbeatSignal = heartbeatTMVar
            , runtimeListenerReadyVar = listenerReadyTVar
            }
      , livenessFile = Just livenessPath
      , gracefulShutdownTimeout = Just defaultGracefulShutdownTimeout
      , logConfig = defaultLogConfig
      , configWorkerId = uuid
      , workerHost = Just (T.pack host)
      , workerMetadata = Nothing
      , workerStaleThreshold = defaultWorkerStaleThreshold
      , cronEnabled = True
      }

-- | This pool's worker registry id, a random UUID the config constructor generated.
workerId :: WorkerConfig n payload -> UUID
workerId = configWorkerId

-- | Run\/shutdown state for a pool.
workerStateVar :: WorkerConfig n payload -> TVar WorkerState
workerStateVar = runtimeStateVar . workerRuntime

-- | Pause state for a pool.
pauseVar :: WorkerConfig n payload -> TVar Bool
pauseVar = runtimePauseVar . workerRuntime

-- | Version of the current pause state.
pauseEpoch :: WorkerConfig n payload -> TVar Word64
pauseEpoch = runtimePauseEpoch . workerRuntime

-- | Signal used to coordinate worker heartbeats.
heartbeatSignal :: WorkerConfig n payload -> TMVar ()
heartbeatSignal = runtimeHeartbeatSignal . workerRuntime

-- | Pulse the heartbeat signal.
pulseHeartbeat :: WorkerConfig n payload -> STM.STM ()
pulseHeartbeat config = void (STM.tryPutTMVar (heartbeatSignal config) ())

-- | State of the pool's notification listener.
listenerReadyVar :: WorkerConfig n payload -> TVar Bool
listenerReadyVar = runtimeListenerReadyVar . workerRuntime

-- | Initiate graceful shutdown of the worker pool.
--
-- Stops claiming new jobs. In-flight jobs get up to 'gracefulShutdownTimeout' to
-- finish. Then the pool exits.
shutdownWorkerPool :: (MonadIO m) => WorkerConfig n payload -> m ()
shutdownWorkerPool config = STM.atomically $ STM.writeTVar (workerStateVar config) ShuttingDown

-- | The pool's state, with a pause reported as paused.
getWorkerState :: (MonadIO m) => WorkerConfig n payload -> m WorkerState
getWorkerState config = STM.atomically $ readEffectiveState config

-- | Whether this pool's LISTEN channels are subscribed (or there is no listener).
getListenerReady :: (MonadIO m) => WorkerConfig n payload -> m Bool
getListenerReady config = STM.readTVarIO (listenerReadyVar config)

-- | Return the runtime to its starting state when a run ends. A shutdown requested
-- between runs is kept for the next run.
resetRuntime :: (MonadIO m) => WorkerConfig n payload -> m ()
resetRuntime config = liftIO . STM.atomically $ do
  STM.writeTVar (runtimeStateVar runtime) Running
  writePause config False
  void $ STM.tryTakeTMVar (runtimeHeartbeatSignal runtime)
  STM.writeTVar (runtimeListenerReadyVar runtime) False
  where
    runtime = workerRuntime config

-- | Set the pause flag, superseding any reading a caller has in flight.
writePause :: WorkerConfig n payload -> Bool -> STM.STM ()
writePause config paused = do
  STM.writeTVar (pauseVar config) paused
  STM.modifyTVar' (pauseEpoch config) (+ 1)

-- | Apply a pause reading taken at @epoch@. A newer write wins.
writePauseIfCurrent :: WorkerConfig n payload -> Word64 -> Bool -> STM.STM ()
writePauseIfCurrent config epoch paused = do
  current <- STM.readTVar (pauseEpoch config)
  when (current == epoch) $ writePause config paused

-- | 'getWorkerState' inside 'UnliftIO.STM.STM'.
readEffectiveState :: WorkerConfig n payload -> STM.STM WorkerState
readEffectiveState config = do
  state <- STM.readTVar (workerStateVar config)
  case state of
    ShuttingDown -> pure ShuttingDown
    _ -> do
      paused <- STM.readTVar (pauseVar config)
      pure $ if paused then Paused else state
