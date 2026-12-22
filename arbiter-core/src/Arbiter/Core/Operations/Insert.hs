{-# LANGUAGE OverloadedStrings #-}

-- | Job insertion, single, batched and as tree nodes.
module Arbiter.Core.Operations.Insert
  ( TraceStamp
  , traceStamp
  , insertJobTreeNodeStamped
  , insertJobTreeLeavesStamped
  , spawnChildren
  , insertJob
  , insertJobsBatch
  , insertJobsBatch_
  ) where

import Control.Monad (void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson (Value)
import Data.Foldable (toList)
import Data.Int (Int64)
import Data.List (mapAccumL)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, isJust, isNothing, mapMaybe)
import Data.Sequence ((|>))
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Text (Text)

import Arbiter.Core.Codec (JobWriteSource (..), jobCodec)
import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions
  ( JobException (..)
  , JobRetryableException (..)
  , throwInternal
  , throwJobGoneIds
  , throwScopedFailure
  )
import Arbiter.Core.Job.Dedup (dedupKeyText, isReplaceDuplicate)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueTable)
import Arbiter.Core.Job.Types
  ( JobPayload
  , JobRead
  , JobWrite
  , claimSeq
  , claimedBy
  , dedupParts
  , groupKey
  , isRollup
  , primaryKey
  )
import Arbiter.Core.Job.Types qualified as JT
import Arbiter.Core.Job.Types.Internal (JobRecord (..))
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.DedupWindows (InsertedRow (..), windowOf, withDedupWindows)
import Arbiter.Core.Operations.Rows (payloadWrite, typedRow)
import Arbiter.Core.Operations.Tree (lockGrowthAncestors)
import Arbiter.Core.Sql.Groups qualified as Tmpl
import Arbiter.Core.Sql.Insert (BatchSource (..), batchFrag, insertFrag, keyOrderedBatchFrag)
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl
import Arbiter.Core.Trace (currentTraceContext, stampTraceContext)

-- | What an insert path puts on its jobs, carrying the ambient trace context.
type TraceStamp payload = JobWrite payload -> JobWrite payload

-- | The stamp for the context in scope. One read covers every job inserted under it.
traceStamp :: (MonadIO m) => m (TraceStamp payload)
traceStamp = stampTraceContext <$> liftIO currentTraceContext

internalStampedRow
  :: (JobPayload payload)
  => TraceStamp payload
  -> Maybe Int64
  -> Maybe Value
  -> Bool
  -> JobWrite payload
  -> JobWriteSource payload
internalStampedRow stamp parent state suspended job =
  let stamped = stamp job
      (encoded, derived) = payloadWrite (JT.payload stamped)
   in JobWriteSource
        { sourceJob = stamped
        , sourceEncoded = encoded
        , sourceColumns = derived
        , sourceParentId = parent
        , sourceParentState = state
        , sourceSuspended = suspended
        }

-- | Internal tree insertion path for engine-owned parent and suspension state.
insertJobTreeNodeStamped
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> Maybe Value
  -> Bool
  -> JobWrite payload
  -> m (Maybe (JobRead payload))
insertJobTreeNodeStamped schemaName tableName stamp parent state suspended job =
  insertJobSource schemaName tableName (internalStampedRow stamp parent state suspended job)

insertJobSource
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobWriteSource payload
  -> m (Maybe (JobRead payload))
insertJobSource schemaName tableName source = do
  let job = sourceJob source
      valuesFrag = insertFrag (jobCodec tableName) source
      query
        | isReplaceDuplicate (JT.dedupKey job) = Tmpl.insertJobReplaceSQL schemaName tableName valuesFrag
        | otherwise = Tmpl.insertJobSQL schemaName tableName valuesFrag

  inserted <- withDbTransaction $ withDedupWindows schemaName tableName insertedRow [job] (const (MA.executeQuery query))
  case inserted of
    raw : _ -> pure (Just raw {payload = JT.payload job})
    []
      | isJust (JT.dedupKey job) -> pure Nothing
      | otherwise -> throwInternal "insertJob: No rows returned from INSERT"

-- | Batch-insert direct tree leaves under one parent.
insertJobTreeLeavesStamped
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Int64
  -> [JobWrite payload]
  -> m [JobRead payload]
insertJobTreeLeavesStamped _ _ _ _ [] = pure []
insertJobTreeLeavesStamped schemaName tableName stamp parent jobs =
  insertBatch schemaName tableName stamp (Just parent) jobs

-- | The source of a batch, dedup-collapsed and stamped, under one parent.
batchSource
  :: (JobPayload payload)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> BatchSource
batchSource schemaName tableName stamp parent jobs
  | severalKeys = (keyOrderedBatchFrag (jobQueueTable schemaName tableName) codec sources) {batchReplaces = replaces}
  | otherwise = (batchFrag codec sources) {batchReplaces = replaces}
  where
    replaces = any (isReplaceDuplicate . JT.dedupKey) collapsed
    -- Two batches that insert the same keys in different orders would deadlock.
    severalKeys = not (null (drop 1 (mapMaybe JT.dedupKey collapsed)))
    collapsed = dedupBatch jobs
    codec = jobCodec tableName
    sources = [internalStampedRow stamp parent Nothing False job | job <- collapsed]

-- | Insert a batch under one parent, returning the rows in input order.
insertBatch
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> m [JobRead payload]
insertBatch schemaName tableName stamp parent jobs =
  withDbTransaction $ inserted >>= traverse typedRow
  where
    insertSource =
      MA.executeQuery . Tmpl.insertJobsBatchSQL schemaName tableName . batchSource schemaName tableName stamp parent
    inserted
      | hasWindow jobs = inputOrder jobs <$> withDedupWindows schemaName tableName insertedRow jobs insertSource
      | otherwise = inputOrder jobs <$> insertSource jobs

-- | Whether a batch has a job with a dedup window.
hasWindow :: [JobWrite payload] -> Bool
hasWindow = any (isJust . windowOf)

-- | The rows of a batch insert in the order of its jobs. A row with a key goes at the
-- first job of that key. The rows with no key are already in order.
inputOrder :: [JobWrite payload] -> [JobRead stored] -> [JobRead stored]
inputOrder jobs inserted = catMaybes . snd $ mapAccumL place (byKey, unkeyed) jobs
  where
    keyOf :: JT.Job p k q i a -> Maybe Text
    keyOf job = dedupKeyText <$> JT.dedupKey job
    byKey = Map.fromList [(key, row) | row <- inserted, Just key <- [keyOf row]]
    unkeyed = filter (isNothing . JT.dedupKey) inserted
    place (keyed, plain) job = case (keyOf job, plain) of
      (Just key, _) -> ((Map.delete key keyed, plain), Map.lookup key keyed)
      (Nothing, row : rest) -> ((keyed, rest), Just row)
      (Nothing, []) -> ((keyed, []), Nothing)

-- | What a dedup window needs from an inserted job. A replaced job has a claim sequence
-- above zero.
insertedRow :: JobRead payload -> InsertedRow
insertedRow job =
  InsertedRow
    { rowId = primaryKey job
    , rowKey = dedupKeyText <$> JT.dedupKey job
    , rowIsNew = claimSeq job == 0
    }

-- | Insert children under a job this worker holds, making it a rollup finalizer.
-- Settle it in the same transaction: the worker acks it after a transactional handler, a
-- batched handler acks it through its callbacks, and any other caller acks it with 'ackJob'.
spawnChildren
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobRead payload
  -> NonEmpty (JobWrite payload)
  -> m (NonEmpty (JobRead payload))
spawnChildren schemaName tableName job children = withDbTransaction $ do
  lockGrowthAncestors schemaName tableName [jobId]
  marked <- MA.executeStatement (Tmpl.beginSpawnSQL schemaName tableName jobId (claimSeq job))
  when (marked == 0) refuseSpawn
  when (Set.size groups > 1)
    $ void
    $ MA.executeStatement (Tmpl.lockGroupKeysSQL schemaName tableName (Set.toAscList groups))
  -- A job with no previous round has no children, so neither statement can match.
  when (isRollup job) $ do
    void $ MA.executeStatement (Tmpl.deleteResultsByParentSQL schemaName tableName jobId)
    void $ MA.executeStatement (Tmpl.detachDLQChildrenSQL schemaName tableName jobId)
  stamp <- traceStamp
  inserted <- insertBatch schemaName tableName stamp (Just jobId) (toList children)
  let writes = dedupBatch (toList children)
      missing = length writes - length inserted
  case NE.nonEmpty inserted of
    Just spawned | missing == 0 -> pure spawned
    _ ->
      scopedRetry $
        "spawnChildren: "
          <> showText missing
          <> " of "
          <> showText (length writes)
          <> " children of job "
          <> showText jobId
          <> " hit a dedup conflict"
  where
    jobId = primaryKey job
    groups = Set.fromList (catMaybes (groupKey job : map JT.groupKey (toList children)))

    scopedRetry :: forall a. Text -> m a
    scopedRetry msg = throwScopedFailure (Retryable (JobRetryableException msg Nothing)) [jobId]

    refuseSpawn :: m ()
    refuseSpawn = do
      alreadySpawned <- MA.queryAny (Tmpl.spawnedAlreadySQL schemaName tableName jobId (claimSeq job))
      if alreadySpawned && isJust (claimedBy job)
        then
          scopedRetry $
            "spawnChildren: job " <> showText jobId <> " already spawned children in this round"
        else throwJobGoneIds "no longer claimed by this worker" [jobId]

-- | Insert a job, returning it with its database-generated fields. 'Nothing' when its
-- dedup key refuses it. Each constructor of 'DedupKey' says when that is. Parent and
-- rollup state come from 'Arbiter.Core.JobTree.insertJobTree'.
insertJob
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobWrite payload
  -> m (Maybe (JobRead payload))
insertJob schemaName tableName job =
  traceStamp >>= \stamp -> insertJobSource schemaName tableName (internalStampedRow stamp Nothing Nothing False job)

-- | 'insertJob' over a batch in one statement, or up to three with dedup windows, returning the jobs inserted or
-- replaced. Jobs sharing a dedup key within the batch collapse the way
-- sequential 'insertJob' calls would.
insertJobsBatch
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> [JobWrite payload]
  -- ^ Jobs to insert
  -> m [JobRead payload]
insertJobsBatch _ _ [] = pure []
insertJobsBatch schemaName tableName jobs =
  traceStamp >>= \stamp -> insertBatch schemaName tableName stamp Nothing jobs

-- | 'insertJobsBatch' discarding the rows, returning the rows affected, dedup replacements included.
insertJobsBatch_
  :: forall m payload
   . (JobPayload payload, MonadArbiter m)
  => SchemaName
  -> TableName
  -> [JobWrite payload]
  -> m Int64
insertJobsBatch_ _ _ [] = pure 0
insertJobsBatch_ schemaName tableName jobs =
  traceStamp >>= \stamp ->
    withDbTransaction $
      if hasWindow jobs
        then
          fmap (fromIntegral . length) . withDedupWindows schemaName tableName keysRow jobs $
            MA.executeQuery . Tmpl.insertJobsBatchKeysSQL schemaName tableName . source stamp
        else MA.executeStatement (Tmpl.insertJobsBatchSQL_ schemaName tableName (source stamp jobs))
  where
    source stamp = batchSource schemaName tableName stamp Nothing
    keysRow (jobId, key, sequenceNo) = InsertedRow {rowId = jobId, rowKey = key, rowIsNew = sequenceNo == 0}

-- | Collapse a batch's own dedup keys in input order, matching sequential 'insertJob'
-- calls. An ignore key keeps its first job, a replace key its last, and a replace
-- anywhere in a key's run wins over the ignores.
dedupBatch :: [JobWrite payload] -> [JobWrite payload]
dedupBatch = toList . snd . foldl' step (Map.empty, Seq.empty)
  where
    step (!seen, !rows) job = case fst (dedupParts (JT.dedupKey job)) of
      Nothing -> (seen, rows |> job)
      Just key -> case Map.lookup key seen of
        Nothing -> (Map.insert key (Seq.length rows) seen, rows |> job)
        Just idx
          | isReplaceDuplicate (JT.dedupKey job) -> (seen, Seq.update idx job rows)
          | otherwise -> (seen, rows)
