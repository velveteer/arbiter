{-# LANGUAGE OverloadedStrings #-}

-- | The sweeps of exhausted and cancelled jobs.
module Arbiter.Core.Operations.Reaper
  ( sweepExhaustedJobs
  , sweepCancelledJobs
  ) where

import Data.Either (fromRight)
import Data.Int (Int64)
import Data.Text (Text)
import UnliftIO (tryAny)

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.DLQ (DLQMoveTarget (..), moveTreeToDLQFields)
import Arbiter.Core.Operations.Lifecycle (CancelledScope (..), deleteCancelledJobs)
import Arbiter.Core.Operations.Sweep (sweepQueues)
import Arbiter.Core.Operations.Tree (TreeLocks (..), lockJobsParentsAndTrees)
import Arbiter.Core.Sql.DLQ qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl

-- | Sweep exhausted jobs across the given queues. Returns the total moved and the
-- queues whose sweep failed, with their errors.
sweepExhaustedJobs
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepExhaustedJobs = sweepQueues sweepExhaustedForQueue

-- | Move each exhausted job to the DLQ via the tree-aware 'moveTreeToDLQFields'. One
-- transaction for the pass, taking every parent and every tree the moves will touch
-- up front. Counts every row moved, the descendants a rollup takes with it included.
sweepExhaustedForQueue
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> m Int64
sweepExhaustedForQueue schemaName tableName = withDbTransaction $ do
  exhausted <- MA.executeQuery (Tmpl.selectExhaustedJobsSQL schemaName tableName exhaustedSweepBatch)
  held <- lockJobsParentsAndTrees schemaName tableName [(jobId, mParentId) | (jobId, _, mParentId) <- exhausted]
  sum <$> traverse (moveOne held) exhausted
  where
    moveOne held (jobId, cseq, mParentId) =
      fromRight 0
        <$> tryAny
          ( uncurry (+)
              <$> moveTreeToDLQFields
                (LocksHeld held)
                Tmpl.MoveIfExhausted
                schemaName
                tableName
                sweepError
                DLQMoveTarget {moveJobId = jobId, moveClaimSeq = cseq, moveParentId = mParentId}
          )
    sweepError = "max attempts exceeded (reaper sweep)"

-- | Per-queue cap on jobs swept to the DLQ in one reaper pass.
exhaustedSweepBatch :: Int
exhaustedSweepBatch = 1000

-- | Sweep force-cancel-flagged jobs whose lease has lapsed across the given queues.
-- A job under a live lease is left for its holder's cancel handler. Returns the
-- total deleted and the queues whose sweep failed, with their errors.
sweepCancelledJobs
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepCancelledJobs = sweepQueues sweepCancelledForQueue

-- | Delete one queue's lease-lapsed flagged jobs, resuming any parents left
-- childless. 'deleteCancelledJobs' runs in its own transaction and re-checks
-- the lease under the row lock.
sweepCancelledForQueue
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> m Int64
sweepCancelledForQueue schemaName tableName = do
  ids <- MA.executeQuery (Tmpl.selectCancelledReapableJobsSQL schemaName tableName cancelledSweepBatch)
  fromIntegral . length <$> deleteCancelledJobs schemaName tableName (LapsedOnly ids)

-- | Per-queue cap on flagged jobs reaped in one pass.
cancelledSweepBatch :: Int
cancelledSweepBatch = 1000
