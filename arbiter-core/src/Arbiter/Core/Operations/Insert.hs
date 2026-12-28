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

import Control.Monad (unless, void, when)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson (Value)
import Data.Foldable (find, toList)
import Data.Int (Int64)
import Data.List (mapAccumL)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes, isJust, isNothing, listToMaybe, mapMaybe)
import Data.Sequence ((|>))
import Data.Sequence qualified as Seq
import Data.Set qualified as Set
import Data.Text (Text)

import Arbiter.Core.Codec (JobWriteSource (..), jobCodec)
import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions
  ( JobException (..)
  , JobRetryException (..)
  , throwInternal
  , throwJobGoneIds
  , throwScopedFailure
  )
import Arbiter.Core.Job.Dedup (dedupKeyText, isReplaceDuplicate)
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason (..))
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueTable)
import Arbiter.Core.Job.Types
  ( JobId (..)
  , JobRead
  , JobWrite
  , QueuePayload
  , StoredJob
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
import Arbiter.Core.Sql.DedupWindows qualified as Tmpl
import Arbiter.Core.Sql.Groups qualified as Tmpl
import Arbiter.Core.Sql.Insert (BatchSource, OnHeldKey (..), batchFrag, insertFrag, keyOrderedBatchFrag)
import Arbiter.Core.Sql.Jobs qualified as Tmpl
import Arbiter.Core.Sql.Tree qualified as Tmpl
import Arbiter.Core.Trace (currentTraceContext, stampTraceContext)

-- | What an insert path puts on its jobs, carrying the ambient trace context.
type TraceStamp payload = JobWrite payload -> JobWrite payload

-- | The stamp for the context in scope. One read covers every job inserted under it.
traceStamp :: (MonadIO m) => m (TraceStamp payload)
traceStamp = stampTraceContext <$> liftIO currentTraceContext

internalStampedRow
  :: (QueuePayload payload)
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
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> Maybe Value
  -> Bool
  -> JobWrite payload
  -> m (InsertResult payload)
insertJobTreeNodeStamped schemaName tableName stamp parent state suspended job =
  insertJobSource schemaName tableName (internalStampedRow stamp parent state suspended job)

insertJobSource
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobWriteSource payload
  -> m (InsertResult payload)
insertJobSource schemaName tableName source = do
  let job = sourceJob source
      valuesFrag = insertFrag (jobCodec tableName) source
      query
        | isReplaceDuplicate (JT.dedupKey job) = Tmpl.insertJobReplaceSQL schemaName tableName valuesFrag
        | otherwise = Tmpl.insertJobSQL schemaName tableName valuesFrag

  withDbTransaction $ do
    inserted <- writeRows schemaName tableName insertedRow [job] (const (MA.executeQuery query))
    let row = (\raw -> raw {payload = JT.payload job}) <$> listToMaybe inserted
    results <- insertResults schemaName tableName [(job, row)]
    maybe (throwInternal "insertJob: no result") pure (listToMaybe results)

-- | Batch-insert direct tree leaves under one parent.
insertJobTreeLeavesStamped
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Int64
  -> [JobWrite payload]
  -> m [InsertResult payload]
insertJobTreeLeavesStamped _ _ _ _ [] = pure []
insertJobTreeLeavesStamped schemaName tableName stamp parent jobs =
  insertBatch schemaName tableName stamp (Just parent) jobs

-- | The source of a batch, dedup-collapsed and stamped, under one parent. Ids follow the
-- input order.
batchSource
  :: (QueuePayload payload)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> BatchSource
batchSource schemaName tableName stamp parent jobs
  | severalKeys = keyOrderedBatchFrag (jobQueueTable schemaName tableName) onHeldKey codec sources
  | otherwise = batchFrag onHeldKey codec sources
  where
    onHeldKey = if any (isReplaceDuplicate . JT.dedupKey) collapsed then ReplaceJob else SkipRow
    -- Two batches that insert the same keys in different orders would deadlock.
    severalKeys = not (null (drop 1 (mapMaybe JT.dedupKey collapsed)))
    collapsed = dedupBatch jobs
    codec = jobCodec tableName
    sources = [internalStampedRow stamp parent Nothing False job | job <- collapsed]

-- | Insert a batch under one parent, returning one result per job in input order.
insertBatch
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> m [InsertResult payload]
insertBatch schemaName tableName stamp parent jobs =
  withDbTransaction $
    insertBatchRows schemaName tableName stamp parent jobs >>= insertResults schemaName tableName

-- | 'insertBatch' returning each job with the row it wrote. Run it in a transaction.
insertBatchRows
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> TraceStamp payload
  -> Maybe Int64
  -> [JobWrite payload]
  -> m [(JobWrite payload, Maybe (JobRead payload))]
insertBatchRows schemaName tableName stamp parent jobs =
  inserted >>= traverse (traverse (traverse typedRow)) . matchRows jobs
  where
    inserted =
      writeRows schemaName tableName insertedRow jobs $
        MA.executeQuery . Tmpl.insertJobsBatchSQL schemaName tableName . batchSource schemaName tableName stamp parent

-- | Insert jobs under their dedup windows, returning the rows that @insert@ returns. A
-- replaced rollup loses the results its old children stored. Run it in a transaction.
writeRows
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> (row -> InsertedRow)
  -> [JobWrite payload]
  -> ([JobWrite payload] -> m [row])
  -> m [row]
writeRows schemaName tableName describe jobs insert = do
  rows <- withDedupWindows schemaName tableName describe jobs insert
  let replaced = [rowId row | row <- map describe rows, not (rowIsNew row)]
  unless (null replaced)
    $ void
    $ MA.executeStatement (Tmpl.deleteResultsByParentsSQL schemaName tableName replaced)
  pure rows

-- | Each job with the row it wrote, if any, in the order of the jobs. The rows with no key
-- are already in order.
matchRows :: [JobWrite payload] -> [StoredJob payload] -> [(JobWrite payload, Maybe (StoredJob payload))]
matchRows jobs inserted = snd (mapAccumL place (filter (isNothing . JT.dedupKey) inserted) indexed)
  where
    indexed = zip [0 :: Int ..] jobs
    byKey = Map.fromList [(key, row) | row <- inserted, Just key <- [keyOf row]]
    runs = Map.fromListWith (flip (<>)) [(key, (idx, job) :| []) | (idx, job) <- indexed, Just key <- [keyOf job]]
    writers = Map.intersectionWith writerOf byKey runs
    place unkeyed (idx, job) = case (keyOf job, unkeyed) of
      (Just key, _) -> (unkeyed, (job, if Map.lookup key writers == Just idx then Map.lookup key byKey else Nothing))
      (Nothing, row : rest) -> (rest, (job, Just row))
      (Nothing, []) -> ([], (job, Nothing))

-- | The index of the job that wrote a key's row, among the jobs with the key. The last
-- replace wins, as in 'dedupBatch'. With no replace it is the first job of the row's
-- strategy, because an open window can refuse the jobs before it.
writerOf :: StoredJob payload -> NonEmpty (Int, JobWrite payload) -> Int
writerOf row run = case NE.nonEmpty (NE.filter (isReplaceDuplicate . JT.dedupKey . snd) run) of
  Just replaces -> fst (NE.last replaces)
  Nothing -> maybe (fst (NE.head run)) fst (find sameStrategy run)
  where
    sameStrategy (_, job) = dedupParts (JT.dedupKey job) == dedupParts (JT.dedupKey row)

keyOf :: JT.Job p k q i a -> Maybe Text
keyOf job = dedupKeyText <$> JT.dedupKey job

-- | The result of each job, given the row it wrote. Reads what holds the key of a job with
-- no row, so run it in the insert's transaction.
insertResults
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [(JobWrite payload, Maybe (JobRead payload))]
  -> m [InsertResult payload]
insertResults schemaName tableName matched = do
  holders <- byDedupKey (Tmpl.keyHoldersSQL schemaName tableName) (mapMaybe keyOf refused)
  -- Only a job with a window reads the window table.
  windows <-
    byDedupKey
      (Tmpl.openDedupWindowsSQL schemaName tableName)
      (filter (`Map.notMember` holders) (map fst (mapMaybe windowOf refused)))
  let reasonFor job key
        | Just jobId <- Map.lookup key holders = HeldByJob (JobId jobId)
        | isJust (windowOf job), Just openUntil <- Map.lookup key windows = HeldByWindow openUntil
        | otherwise = HolderGone
      result (_, Just row) = pure (written row)
      result (job, Nothing) = case keyOf job of
        Just key -> pure (Skipped (reasonFor job key))
        Nothing -> throwInternal "insertJob: No rows returned from INSERT"
  traverse result matched
  where
    refused = [job | (job, Nothing) <- matched]

-- | The rows a lookup by dedup key returns, by key. Runs no statement for no keys.
byDedupKey :: (MonadArbiter m) => ([Text] -> MA.Query (Text, a)) -> [Text] -> m (Map.Map Text a)
byDedupKey _ [] = pure Map.empty
byDedupKey statement keys = Map.fromList <$> MA.executeQuery (statement (Set.toAscList (Set.fromList keys)))

-- | A replaced job has a claim sequence above zero.
written :: JobRead payload -> InsertResult payload
written row
  | isNewRow (claimSeq row) = Inserted row
  | otherwise = Replaced row

isNewRow :: Int64 -> Bool
isNewRow = (== 0)

-- | What a dedup window needs from an inserted job.
insertedRow :: StoredJob payload -> InsertedRow
insertedRow job =
  InsertedRow
    { rowId = unJobId (primaryKey job)
    , rowKey = keyOf job
    , rowIsNew = isNewRow (claimSeq job)
    }

-- | Insert children under a job this worker holds, making it a rollup finalizer.
-- Settle it in the same transaction: the worker acks it after a transactional handler, a
-- batched handler acks it through its callbacks, and any other caller acks it with 'ackJob'.
spawnChildren
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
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
    void $ MA.executeStatement (Tmpl.deleteResultsByParentsSQL schemaName tableName [jobId])
    void $ MA.executeStatement (Tmpl.detachDLQChildrenSQL schemaName tableName jobId)
  stamp <- traceStamp
  inserted <- mapMaybe snd <$> insertBatchRows schemaName tableName stamp (Just jobId) (toList children)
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
    jobId = unJobId (primaryKey job)
    groups = Set.fromList (catMaybes (groupKey job : map JT.groupKey (toList children)))

    scopedRetry :: forall a. Text -> m a
    scopedRetry msg = throwScopedFailure (JobRetry (JobRetryException msg Nothing)) [jobId]

    refuseSpawn :: m ()
    refuseSpawn = do
      alreadySpawned <- MA.queryAny (Tmpl.spawnedAlreadySQL schemaName tableName jobId (claimSeq job))
      if alreadySpawned && isJust (claimedBy job)
        then
          scopedRetry $
            "spawnChildren: job " <> showText jobId <> " already spawned children in this round"
        else throwJobGoneIds "no longer claimed by this worker" [jobId]

-- | Insert a job, returning it with its database-generated fields, or why its dedup key
-- refused it. Parent and rollup state come from 'Arbiter.Core.JobTree.insertJobTree'.
insertJob
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> JobWrite payload
  -> m (InsertResult payload)
insertJob schemaName tableName job =
  traceStamp >>= \stamp -> insertJobSource schemaName tableName (internalStampedRow stamp Nothing Nothing False job)

-- | 'insertJob' over a batch, returning one result per job in input order. It is one
-- statement, plus one when a key refuses a job and more for dedup windows. Jobs
-- sharing a dedup key within the batch collapse into one. The others are 'HeldByJob' it.
--
-- Concurrent batches that mix 'Arbiter.Core.Job.Types.ReplaceDuplicate' jobs with new jobs
-- in shared groups can deadlock. Retry the batch when Postgres reports one.
insertJobsBatch
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> [JobWrite payload]
  -- ^ Jobs to insert
  -> m [InsertResult payload]
insertJobsBatch _ _ [] = pure []
insertJobsBatch schemaName tableName jobs =
  traceStamp >>= \stamp -> insertBatch schemaName tableName stamp Nothing jobs

-- | 'insertJobsBatch' discarding the rows, returning the rows affected, dedup replacements included.
insertJobsBatch_
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> [JobWrite payload]
  -> m Int64
insertJobsBatch_ _ _ [] = pure 0
insertJobsBatch_ schemaName tableName jobs =
  traceStamp >>= \stamp ->
    withDbTransaction $
      if any needsRows jobs
        then
          fmap (fromIntegral . length) . writeRows schemaName tableName keysRow jobs $
            MA.executeQuery . Tmpl.insertJobsBatchKeysSQL schemaName tableName . source stamp
        else MA.executeStatement (Tmpl.insertJobsBatchSQL_ schemaName tableName (source stamp jobs))
  where
    source stamp = batchSource schemaName tableName stamp Nothing
    needsRows job = isJust (windowOf job) || isReplaceDuplicate (JT.dedupKey job)
    keysRow (jobId, key, sequenceNo) = InsertedRow {rowId = jobId, rowKey = key, rowIsNew = isNewRow sequenceNo}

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
