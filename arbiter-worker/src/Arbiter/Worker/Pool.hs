{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
-- Pools run through 'Arbiter.Worker.runWorkerPools'.
--
-- Execution of one worker pool and its job lifecycle. Multi-queue
-- orchestration lives in "Arbiter.Worker.MultiQueue".
module Arbiter.Worker.Pool
  ( runWorkerPool
  , throwIfInvalid

    -- * Testing internals
  , runWorkerPoolWithCron
  ) where

import Arbiter.Core.Cron (Cron)
import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as Arb
import Arbiter.Core.Job.Schema (SchemaName)
import Arbiter.Core.Job.Schema qualified as Schema
import Arbiter.Core.JobResult
import Arbiter.Core.Listen qualified as Listen
import Arbiter.Core.MonadArbiter (MonadArbiter (..), getSchema, withDbTransaction)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.QueuePayload (QueuePayload (cronSchedules))
import Arbiter.Core.Threads (micros)
import Arbiter.Core.Trace (ConsumeShape, consumeSpanFor, toConsumeShape)
import Control.Exception qualified as E
import Control.Monad (forever, replicateM, unless, void, (>=>))
import Control.Monad.IO.Class (MonadIO, liftIO)
import Control.Monad.Trans.Class (lift)
import Control.Monad.Trans.Cont (ContT (..), evalContT)
import Data.ByteString (ByteString)
import Data.Foldable (traverse_)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Data.Time (NominalDiffTime)
import System.Directory (removeFile)
import UnliftIO
  ( MonadUnliftIO
  , STM
  , TVar
  , atomically
  , checkSTM
  , finally
  , mask
  , newTVarIO
  , orElse
  , readTVar
  , readTVarIO
  , registerDelay
  , takeTMVar
  , timeout
  , tryAny
  , writeTVar
  )
import UnliftIO.Async qualified as Async
import UnliftIO.Concurrent (threadDelay)
import UnliftIO.Exception (toSyncException)

import Arbiter.Worker.ChannelHandlers
  ( handleCancelNotif
  , handleCronRunNotif
  , handlePauseNotif
  )
import Arbiter.Worker.Config
import Arbiter.Worker.Cron.Scheduler (runCronScheduler)
import Arbiter.Worker.Cron.Types (cronName)
import Arbiter.Worker.Dispatcher
import Arbiter.Worker.Heartbeat (PoolGuard, newHeartbeatGuard, runHeartbeatGuard)
import Arbiter.Worker.Logger
import Arbiter.Worker.Logger.Internal (tryWarn, tryWarnWith)
import Arbiter.Worker.Processing (workerLoop)
import Arbiter.Worker.Retry (spawnRetried)
import Arbiter.Worker.Settlement (PoolMode, poolEffects, poolMode)
import Arbiter.Worker.WorkQueue (WorkQueue, busyCount, inFlight, newWorkQueue, queuedCount)
import Arbiter.Worker.WorkerState (isShuttingDown)

-- | Throw 'WorkerConfigException' for an invalid config.
throwIfInvalid :: (MonadIO m) => WorkerConfig n payload -> m ()
throwIfInvalid config = either (liftIO . E.throwIO . WorkerConfigException) pure (validateWorkerConfig config)

-- | The span shape for claims made by a pool.
poolSpanShape :: WorkerConfig m payload -> ConsumeShape
poolSpanShape = toConsumeShape . handlerBatchSize

-- | Run a worker pool until 'shutdownWorkerPool', then drain within
-- 'gracefulShutdownTimeout'. A blocked claim does not extend the drain, but the return
-- waits for a running statement that the driver cannot cancel. The writes to the
-- worker's registry row have a short time limit of their own.
-- Throws 'WorkerConfigException' for an invalid config.
-- When a pool thread dies while the pool runs, the pool drains the same way, then throws
-- 'WorkerPoolCrashed'. A thread that dies during the drain is only logged.
-- A config can run again after its run returns. Runs no reaper. A run through
-- 'Arbiter.Worker.runWorkerPools' adds one.
runWorkerPool
  :: forall payload m
   . ( EncodeJobResult (ResultOf m payload)
     , QueueOperation m payload
     )
  => WorkerConfig m payload
  -> m ()
runWorkerPool = runWorkerPoolWithCron (cronSchedules @payload)

-- | 'runWorkerPool' with the given cron schedules in place of the payload's
-- 'Arbiter.Core.QueuePayload.cronSchedules'. For tests. A schedule fires only when its row exists.
runWorkerPoolWithCron
  :: forall payload m
   . ( EncodeJobResult (ResultOf m payload)
     , QueueOperation m payload
     )
  => [Cron payload]
  -> WorkerConfig m payload
  -> m ()
runWorkerPoolWithCron schedules cfg = do
  let config = cfg {logConfig = withIdentity ("worker_id" .= workerId cfg) (logConfig cfg)}
  throwIfInvalid config
  (`finally` resetRuntime config) $ do
    let workerCap = workerCount config
        queueName = Arb.queueTable payload m
        cronJobs = if cronEnabled config then schedules else []
        -- Built once for the pool.
        consumeSpan = consumeSpanFor queueName (poolSpanShape config)

    schemaName <- getSchema
    workQueue <- newWorkQueue
    guard <- newHeartbeatGuard config
    let statements =
          Ops.mkJobStatements @payload
            schemaName
            queueName
            (handlerBatchSize config)
            workerCap
            (visibilityTimeout config)
            (workerId config)
    leaving <- newTVarIO False
    mode <- containCancelled leaving <$> poolMode config statements
    effectsFor <- poolEffects config statements consumeSpan

    tryWarnWith
      (logConfig config)
      "Worker registry insert failed, starting paused"
      (Just True)
      (registerSelf config schemaName queueName)
      >>= traverse_ (atomically . writePause config)

    jobsNotified <- newTVarIO False
    cronRunVar <- newTVarIO False
    let handlers = poolChannels config cronJobs guard schemaName queueName jobsNotified cronRunVar

    unless (cronEnabled config || null schedules) $
      tryLog
        (logConfig config)
        Info
        ("Cron scheduling is off for this pool, schedules: " <> T.intercalate ", " (map cronName schedules))

    (firstEnded, deregistered) <- evalContT $ do
      withLivenessFile config
      mListener <- lift getListener
      listenerReady <- case mListener of
        Nothing -> do
          lift $ tryLog (logConfig config) Info "No listen connection, running poll-only"
          pure (pure True)
        Just listener ->
          ContT $
            Listen.withChannels listener (toHubLog (logConfig config)) handlers
      void . ContT $ Async.withAsync (publishListenerReady config listenerReady)
      let spawn = spawnRetried (workerStateVar config) (logConfig config) (Just queueName)
      heartbeat <-
        spawn "Worker heartbeat" $
          heartbeatLoop config schemaName queueName
      jobGuard <-
        spawn "Job heartbeat guard" $
          void (runHeartbeatGuard guard)
      dispatcher <-
        spawn "Dispatcher" $
          runDispatcher config workerCap statements workQueue jobsNotified
      workers <-
        replicateM workerCap
          $ flaggingExit leaving (spawn "Worker thread")
          $ workerLoop config guard mode effectsFor workQueue
      crons <-
        sequence
          [ spawn "Cron scheduler" $
              runCronScheduler (logConfig config) (workerStateVar config) cronRunVar schemaName queueName cronJobs
          | not (null cronJobs)
          ]

      let threads = dispatcher : jobGuard : heartbeat : crons <> workers
          logDeath = either (tryLog (logConfig config) Error . ("Thread pool exception: " <>) . displayEx) pure
          shutdownRequested = isShuttingDown (workerStateVar config) >>= checkSTM
      -- A blocked claim keeps every thread alive, so the shutdown signal also starts the drain.
      firstEnded <-
        atomically $
          (Just <$> Async.waitAnyCatchSTM threads) `orElse` (Nothing <$ shutdownRequested)
      lift $ traverse_ (logDeath . snd) firstEnded

      deregistered <-
        lift $
          shutdownPool
            config
            schemaName
            workQueue
            (void (Async.waitCatchSTM dispatcher))
            (traverse_ Async.waitCatchSTM workers)
      lift $ traverse_ (Async.poll >=> traverse_ logDeath) (filter ((/= fmap fst firstEnded) . Just) threads)
      pure (firstEnded, deregistered)

    -- The ended threads no longer hold the pool's connections.
    unless deregistered . void $ deregister config schemaName
    traverse_ (either (liftIO . E.throwIO . WorkerPoolCrashed) pure . snd) firstEnded

-- | Spawn a thread, and set the flag before the end of the scope cancels it.
flaggingExit :: (MonadUnliftIO m) => TVar Bool -> (m () -> ContT r m a) -> m () -> ContT r m a
flaggingExit leaving spawn action =
  ContT $ \continue -> mask $ \restore ->
    runContT (spawn (restore action)) $ \thread ->
      restore (continue thread) `finally` atomically (writeTVar leaving True)

-- | Make an 'Async.AsyncCancelled' that the handler throws a failure of its job. The flag tells
-- it from the pool's own cancel.
containCancelled :: TVar Bool -> PoolMode m payload -> PoolMode m payload
containCancelled leaving mode jobs callbacks =
  mode jobs callbacks `E.catch` \Async.AsyncCancelled -> do
    fromPool <- readTVarIO leaving
    E.throwIO (if fromPool then E.toException Async.AsyncCancelled else toSyncException Async.AsyncCancelled)

-- | The pool's NOTIFY channel names and their handlers. The cron run channel is
-- subscribed only when the pool has cron jobs.
poolChannels
  :: (MonadIO m)
  => WorkerConfig n payload
  -> [Cron payload]
  -> PoolGuard payload
  -> SchemaName
  -> Text
  -> TVar Bool
  -> TVar Bool
  -> [(ByteString, Listen.Notification -> m ())]
poolChannels config cronJobs guard schemaName queueName jobsNotified cronRunVar =
  [ (createChannel, const (atomically (writeTVar jobsNotified True)))
  , (pauseChannel, handlePauseNotif config)
  , (cancelChannel, handleCancelNotif config guard)
  ]
    <> [(cronRunChannel, handleCronRunNotif cronNames cronRunVar) | not (null cronJobs)]
  where
    createChannel = TE.encodeUtf8 (Schema.notificationChannelForTable queueName)
    pauseChannel = TE.encodeUtf8 (Schema.pauseNotifyChannel schemaName queueName)
    cancelChannel = TE.encodeUtf8 (Schema.cancelNotifyChannel schemaName queueName)
    cronRunChannel = TE.encodeUtf8 (Schema.cronRunNotifyChannel schemaName)
    cronNames = Set.fromList (map cronName cronJobs)

-- | Flip 'listenerReadyVar' once the pool's channels are subscribed. Runs
-- alongside the pool. Startup does not wait on it.
publishListenerReady :: (MonadUnliftIO m) => WorkerConfig n payload -> STM Bool -> m ()
publishListenerReady config ready =
  atomically $ do
    ready >>= checkSTM
    writeTVar (listenerReadyVar config) True

-- | Remove the liveness file when the pool exits, after the drain.
withLivenessFile :: (MonadUnliftIO m) => WorkerConfig n payload -> ContT r m ()
withLivenessFile config =
  traverse_
    (\path -> ContT $ \continue -> continue () `finally` (void . tryAny . liftIO . removeFile) path)
    (livenessFile config)

-- | Re-insert the worker's registry row, returning the effective paused state for the
-- caller to seed 'Arbiter.Worker.Config.pauseVar' with.
registerSelf :: (MonadArbiter m) => WorkerConfig n payload -> SchemaName -> Text -> m (Maybe Bool)
registerSelf config schemaName queueName =
  Ops.registerWorker
    schemaName
    (workerId config)
    queueName
    (workerHost config)
    (Just (fromIntegral (workerCount config)))
    (workerStaleThreshold config)
    (workerMetadata config)

-- | Mark shutting-down, drain, then 'deregister', and tell whether the row's delete ran. Every
-- write is best-effort and logged when it fails.
shutdownPool
  :: (MonadArbiter m)
  => WorkerConfig n payload
  -> SchemaName
  -> WorkQueue a
  -> STM ()
  -- ^ Retries until the dispatcher has stopped claiming.
  -> STM ()
  -- ^ Retries until every worker thread has died.
  -> m Bool
shutdownPool config schemaName workQueue claimsStopped workersDead = do
  shutdownWorkerPool config
  let wid = workerId config
      logCfg = logConfig config
      markShuttingDown =
        tryWarn logCfg "Failed to mark worker shutting down" . withRegistryLimit $
          Ops.markWorkerShuttingDown schemaName wid
  drainPool logCfg (gracefulShutdownTimeout config) markShuttingDown workQueue claimsStopped workersDead
  deregister config schemaName

-- | Delete the worker's registry row within 'registryWriteLimit', and tell whether the delete ran.
deregister :: (MonadArbiter m) => WorkerConfig n payload -> SchemaName -> m Bool
deregister config schemaName =
  tryWarnWith logCfg "Failed to deregister worker" (Just False) (timeout (micros registryWriteLimit) delete)
    >>= maybe expired pure
  where
    logCfg = logConfig config
    delete = True <$ withRegistryLimit (Ops.deregisterWorker schemaName (workerId config))
    expired = False <$ tryLog logCfg Warning "Deregistering the worker timed out"

-- | Run a registry write under a statement timeout of 'registryWriteLimit'. The server ends a
-- lock wait that the driver cannot cancel.
withRegistryLimit :: (MonadArbiter m) => m a -> m a
withRegistryLimit write = withDbTransaction (Ops.setLocalStatementTimeout registryWriteLimit *> write)

-- | Time limit for one registry write of the shutdown.
registryWriteLimit :: NominalDiffTime
registryWriteLimit = 2

-- | How often an unbounded drain logs its progress.
drainProgressInterval :: NominalDiffTime
drainProgressInterval = 10

-- | Run @announce@, then wait for the dispatcher to stop, the work queue to drain and all
-- worker threads to go idle, optionally bounded by a timeout. Stops waiting once every
-- worker thread has died. Logs the entry, progress every 'drainProgressInterval' when no
-- timeout is set, and the result.
drainPool
  :: (MonadUnliftIO m)
  => LogConfig
  -> Maybe NominalDiffTime
  -> m ()
  -> WorkQueue a
  -> STM ()
  -> STM ()
  -> m ()
drainPool logCfg mTimeout announce workQueue claimsStopped workersDead = do
  tryLog logCfg Info "Starting graceful shutdown. Draining in-flight jobs..."
  result <- Async.race (maybe (forever logProgress) (threadDelay . micros) mTimeout) (announce *> waitForDrain)
  case result of
    Right True -> tryLog logCfg Info "All workers are now idle. Graceful shutdown complete."
    Right False ->
      tryLog logCfg Warning "Every worker thread died. Claimed jobs still queued wait for their leases to lapse."
    Left () -> tryLog logCfg Warning "Graceful shutdown timed out. Some jobs may still be in-flight."
  where
    waitForDrain = atomically (claimsStopped *> ((True <$ idle) `orElse` (False <$ workersDead)))
    idle = inFlight workQueue >>= checkSTM . (== 0)
    logProgress = do
      threadDelay (micros drainProgressInterval)
      (busy, qLen) <- atomically ((,) <$> busyCount workQueue <*> queuedCount workQueue)
      tryLog logCfg Info $
        "Graceful shutdown: waiting for "
          <> showText busy
          <> " busy worker(s), "
          <> showText qLen
          <> " job(s) in queue..."

-- | Ticks at most once per 'workerHeartbeatInterval', gated by a proof-of-work signal unless paused.
-- Each tick bumps @arbiter_workers.last_heartbeat@, reconciles the registry
-- @paused@ flag into local state, and re-registers if the sweeper deleted
-- the row.
heartbeatLoop
  :: (MonadArbiter m)
  => WorkerConfig n payload
  -> SchemaName
  -> Text
  -- ^ Queue name (used when the row needs re-registering).
  -> m ()
heartbeatLoop config schemaName queueName = do
  gate <- newFailureGate
  tick gate
  forever $ throttledWait *> tick gate
  where
    logCfg = logConfig config
    sig = heartbeatSignal config
    readShuttingDown = isShuttingDown (workerStateVar config)
    cadenceMicros = micros (workerHeartbeatInterval config)
    throttledWait = do
      delayVar <- registerDelay cadenceMicros
      atomically $ do
        readTVar delayVar >>= checkSTM
        paused <- readTVar (pauseVar config)
        unless paused $ takeTMVar sig
    tick gate = do
      traverse_
        (\path -> tryWarn logCfg "Liveness probe write failed" (liftIO $ writeFile path ""))
        (livenessFile config)
      epoch <- readTVarIO (pauseEpoch config)
      result <-
        tryReported logCfg Warning gate "Worker registry heartbeat" $
          Ops.heartbeatWorker schemaName (workerId config)
      traverse_ (maybe (reregister epoch) (reconcile epoch)) result
    reregister epoch = do
      shutting <- atomically readShuttingDown
      unless shutting $ do
        tryLog logCfg Warning "Worker registry row missing, re-registering"
        tryWarnWith logCfg "Worker re-registration failed" Nothing (registerSelf config schemaName queueName)
          >>= traverse_ (reconcile epoch)
    reconcile epoch registryPaused =
      atomically $ do
        shutting <- readShuttingDown
        unless shutting $ writePauseIfCurrent config epoch registryPaused
