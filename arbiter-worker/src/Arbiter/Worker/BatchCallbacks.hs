-- | The callbacks a batch handler settles its jobs with. "Arbiter.Worker.Config" exports the
-- record without its constructor.
module Arbiter.Worker.BatchCallbacks
  ( BatchCallbacks (..)
  , hoistBatchCallbacks
  ) where

import Arbiter.Core.Job.Types (JobRead, JobWrite)
import Data.List.NonEmpty (NonEmpty)
import Data.Text (Text)
import Data.Time (NominalDiffTime)

-- | Per-job finalizers passed to a batched handler. When the handler returns, untouched
-- jobs are reprocessed after the lease expires, and their attempt is used. When it throws,
-- untouched jobs fail. A 'Arbiter.Core.Exceptions.JobReleaseException' releases them with
-- their attempt restored. A 'Arbiter.Core.Exceptions.JobScopedFailure' that names jobs
-- in the batch fails only those jobs. A 'Arbiter.Core.Exceptions.JobGoneException' that
-- names jobs in the batch reports only those jobs as unavailable, or as cancelled
-- after a force-cancel. Both release the rest. The @With@ variants store a result for
-- the job's parent rollup or its archive entry.
--
-- Each callback commits in its own transaction. Inside
-- 'Arbiter.Core.MonadArbiter.withDbTransaction', it runs as a savepoint in the
-- outer transaction. The success hook fires at savepoint release. An outer
-- rollback reprocesses the job after its lease expires.
--
-- 'ack', 'ackWith' and 'spawn' abort the handler if another worker holds the
-- job. The abort releases the siblings still unfinalized.
data BatchCallbacks m payload result = BatchCallbacks
  { ack :: JobRead payload -> m ()
  -- ^ Ack and fire 'Arbiter.Core.Job.Types.onJobSuccess', storing no result.
  -- Available on any queue. A job acked this way is absent from its parent
  -- rollup's child results and leaves its archive entry's result @NULL@.
  , ackWith :: JobRead payload -> result -> m ()
  -- ^ Ack, store the result for the parent rollup or the job's archive entry,
  -- fire 'Arbiter.Core.Job.Types.onJobSuccess'.
  , ackAll :: [JobRead payload] -> m ()
  -- ^ Bulk-'ack' in one parent-aware transaction, storing no results. Fires
  -- 'Arbiter.Core.Job.Types.onJobSuccess' per acked job. A job another worker
  -- holds is reported and skipped. The handler continues.
  , ackAllWith :: [(JobRead payload, result)] -> m ()
  -- ^ 'ackAll' storing each job's result for its parent rollup or archive entry.
  -- If a result throws, no job in the call is acked.
  , retry :: JobRead payload -> Text -> m ()
  -- ^ Retry with backoff, then DLQ at the job's @maxAttempts@. Fires
  -- 'Arbiter.Core.Job.Types.onJobFailure', then 'Arbiter.Core.Job.Types.onJobRetry' or
  -- 'Arbiter.Core.Job.Types.onJobFailedAndMovedToDLQ'.
  , retryAfter :: JobRead payload -> NominalDiffTime -> Text -> m ()
  -- ^ 'retry' after a delay in seconds, at most one year, in place of the backoff.
  , deadLetter :: JobRead payload -> Text -> m ()
  -- ^ Straight to the DLQ. Fires 'Arbiter.Core.Job.Types.onJobFailure' and
  -- 'Arbiter.Core.Job.Types.onJobFailedAndMovedToDLQ'.
  , retryAll :: [JobRead payload] -> Text -> m ()
  -- ^ 'retry' for every job, in one transaction.
  , deadLetterAll :: [JobRead payload] -> Text -> m ()
  -- ^ 'deadLetter' for every job, in one transaction.
  , cancelBranch :: JobRead payload -> Text -> m ()
  -- ^ Cancel the job's branch: its parent with all descendants, or the job's own
  -- subtree when it has no parent. Fires 'Arbiter.Core.Job.Types.onJobCancelled'.
  , cancelTree :: JobRead payload -> Text -> m ()
  -- ^ Cancel the whole tree from the root down. Fires
  -- 'Arbiter.Core.Job.Types.onJobCancelled'.
  , releaseAfterLease :: JobRead payload -> m ()
  -- ^ Reprocess after the lease expires. Records no failure and consumes no attempt.
  -- Fires no hook unless the job is no longer this worker's.
  , releaseAfter :: JobRead payload -> NominalDiffTime -> m ()
  -- ^ 'releaseAfterLease' with a delay in seconds, at most one year, in place of the lease's end. With no
  -- failed attempt, the job does not hold its group while it waits. 'retryAfter' holds the group.
  , spawn :: JobRead payload -> NonEmpty (JobWrite payload) -> m ()
  -- ^ Insert children under this job and suspend it, in one transaction. Fires
  -- 'Arbiter.Core.Job.Types.onJobSuccess'. The children are claimable once it
  -- commits, while the handler may still be running. Inside
  -- 'Arbiter.Core.MonadArbiter.withDbTransaction' they wait for the outer commit.
  }

-- | Callbacks for @m@, called from @n@ through the given natural transformation.
-- It must be a monad morphism that keeps the worker's connection and schema. Each
-- callback then joins the handler's transaction.
hoistBatchCallbacks :: (forall a. m a -> n a) -> BatchCallbacks m payload result -> BatchCallbacks n payload result
hoistBatchCallbacks nat callbacks =
  BatchCallbacks
    { ack = nat . ack callbacks
    , ackWith = \job result -> nat (ackWith callbacks job result)
    , ackAll = nat . ackAll callbacks
    , ackAllWith = nat . ackAllWith callbacks
    , retry = \job msg -> nat (retry callbacks job msg)
    , retryAfter = \job delay msg -> nat (retryAfter callbacks job delay msg)
    , deadLetter = \job msg -> nat (deadLetter callbacks job msg)
    , retryAll = \jobs msg -> nat (retryAll callbacks jobs msg)
    , deadLetterAll = \jobs msg -> nat (deadLetterAll callbacks jobs msg)
    , cancelBranch = \job msg -> nat (cancelBranch callbacks job msg)
    , cancelTree = \job msg -> nat (cancelTree callbacks job msg)
    , releaseAfterLease = nat . releaseAfterLease callbacks
    , releaseAfter = \job delay -> nat (releaseAfter callbacks job delay)
    , spawn = \job children -> nat (spawn callbacks job children)
    }
