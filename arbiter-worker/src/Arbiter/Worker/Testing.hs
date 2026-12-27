{-# LANGUAGE RequiredTypeArguments #-}
{-# LANGUAGE TypeAbstractions #-}

-- | Run a queue inside a test, with no pool and no waiting.
--
-- @
-- config <- Worker.workerConfig 1 processEmail
-- runDb $ do
--   signUp "alice\@example.com"
--   queued <- Testing.enqueuedJobs EmailPayload
--   settled <- Testing.drainQueue config
--   liftIO $ map payload queued \`shouldBe\` [SendWelcome "alice\@example.com"]
--   liftIO $ map snd settled \`shouldBe\` [Testing.Completed]
-- @
module Arbiter.Worker.Testing
  ( enqueuedJobs
  , drainQueue
  , Settled (..)
  ) where

import Arbiter.Core.Exceptions (JobForceCancelled (..), throwParsing)
import Arbiter.Core.HighLevel (QueueOperation)
import Arbiter.Core.HighLevel qualified as Arb
import Arbiter.Core.Job.Types
  ( CancelEvent (cancelReason)
  , DeadLetterEvent (deadLetterError)
  , JobRead
  , ObservabilityHooks (..)
  , RetryEvent (retryDelay)
  , defaultObservabilityHooks
  , primaryKey
  )
import Arbiter.Core.JobResult (EncodeJobResult)
import Arbiter.Core.MonadArbiter (ResultOf, getSchema)
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.Trace (consumeSpanFor, toConsumeShape)
import Control.Monad (unless)
import Control.Monad.Class.MonadTime.SI (getMonotonicTime)
import Control.Monad.IO.Class (liftIO)
import Data.Foldable (traverse_)
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import UnliftIO (atomicModifyIORef', handle, newIORef, readIORef)
import UnliftIO.Async (withAsync)

import Arbiter.Worker.Batch (newHandoff, runBatch)
import Arbiter.Worker.Config (WorkerConfig (..), handlerBatchSize, withHooks, workerId)
import Arbiter.Worker.Heartbeat (newHeartbeatGuard, runHeartbeatGuard)
import Arbiter.Worker.Pool (throwIfInvalid)
import Arbiter.Worker.Settlement (poolEffects, poolMode)

-- | How a drained job ended.
data Settled
  = -- | Acked.
    Completed
  | -- | Spawned children, and waits for them to finish. It settles again after them.
    Spawned
  | -- | Failed, with a retry after this delay in seconds.
    Retrying NominalDiffTime
  | -- | Moved to the DLQ with this error.
    DeadLettered Text
  | -- | Cancelled for this reason.
    Cancelled Text
  deriving stock (Eq, Show)

-- | Every job in the queue, oldest first, with scheduled and suspended jobs included.
enqueuedJobs :: forall payload -> forall m. (QueueOperation m payload) => m [JobRead payload]
enqueuedJobs payload @m =
  getSchema >>= \schemaName ->
    Ops.listJobsFilteredOrdered schemaName (Arb.queueTable payload m) [] (Just Ops.JsId) (Just Ops.SortAsc) maxBound 0
      >>= traverse Ops.typedRow

-- | Run the config's handler on the calling thread until a claim returns no job, and return
-- the settled jobs in order. A claim that a rate limit empties ends the drain. A job runs
-- through the same claim, settle and hook code as in a pool. The jobs that a handler
-- enqueues or spawns run too.
--
-- A scheduled job, a job that waits for a retry and a job over a limit stay in the queue.
-- To run a delayed one, call 'Arb.promoteJob' and drain again. A released job is not in the
-- result. A handler that releases with a delay of zero drains without end. Throws
-- 'Arbiter.Core.Exceptions.ParsingException' for a payload that does not decode. Runs no
-- cron schedules and no maintenance.
drainQueue
  :: forall payload m
   . (EncodeJobResult (ResultOf m payload), QueueOperation m payload)
  => WorkerConfig m payload
  -> m [(JobRead payload, Settled)]
drainQueue poolConfig = do
  throwIfInvalid poolConfig
  settledRef <- newIORef []
  schemaName <- getSchema
  let config = withHooks (recording settledRef <>) poolConfig
      queueName = Arb.queueTable payload m
      batchSize = handlerBatchSize config
      statements =
        Ops.mkJobStatements @payload schemaName queueName batchSize oneBatch (visibilityTimeout config) (workerId config)
  guard <- newHeartbeatGuard config
  mode <- poolMode config statements
  effectsFor <- poolEffects config statements (consumeSpanFor queueName (toConsumeShape batchSize))
  let runJobs claimedAt jobs = liftIO . handle (\JobForceCancelled {} -> pure ()) $ do
        handoff <- newHandoff guard claimedAt
        runBatch (effectsFor jobs) guard mode handoff jobs
      drain = do
        claimedAt <- liftIO getMonotonicTime
        Ops.Claimed {claimedJobs = batches, rejectedRows, unseededKeys} <- Ops.claimJobsBatchedCached statements oneBatch
        traverse_ (throwParsing . snd) rejectedRows
        traverse_ (runJobs claimedAt) batches
        Ops.seedUnseededKeys unseededKeys
        unless (null batches && null unseededKeys) drain
  withAsync (runHeartbeatGuard guard) (const drain)
  reverse <$> readIORef settledRef
  where
    recording ref =
      defaultObservabilityHooks
        { onJobSuccess = \job _ -> do
            -- A job that waits for its children is still in the queue.
            waiting <- Arb.jobExists (primaryKey job)
            record ref job (if waiting then Spawned else Completed)
        , onJobRetry = \job event -> record ref job (Retrying (retryDelay event))
        , onJobFailedAndMovedToDLQ = \job event -> record ref job (DeadLettered (deadLetterError event))
        , onJobCancelled = \job event -> record ref job (Cancelled (cancelReason event))
        }
    record ref job settled = atomicModifyIORef' ref (\seen -> ((job, settled) : seen, ()))

-- | A drain claims one batch at a time.
oneBatch :: Int
oneBatch = 1
