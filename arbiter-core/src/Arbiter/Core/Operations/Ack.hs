-- | Acks, single and batched.
module Arbiter.Core.Operations.Ack
  ( archivesOnAck
  , ackJob
  , ackJobStoring
  , AckStatements (..)
  , mkAckStatements
  , ackJobWith
  , ackJobsBatch
  , ackJobsBatchStoring
  , ackJobsBatchWith
  , storeAckedResult
  , storeAckedResults
  ) where

import Control.Monad (void, when)
import Data.Aeson (Value)
import Data.Either (partitionEithers)
import Data.Foldable (traverse_)
import Data.Int (Int64)
import Data.Map.Strict qualified as Map
import Data.Maybe (mapMaybe)
import Data.Set qualified as Set

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobId (..), JobRead, archiveFor, claimSeq, isRollup, parentId, primaryKey)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0Prepared, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Archive (updateArchiveResult, updateArchiveResultsBatch)
import Arbiter.Core.Operations.Results (insertResult, insertResultsBatch)
import Arbiter.Core.Operations.Tree (lockJobParents)
import Arbiter.Core.Sql.Lifecycle qualified as Tmpl
import Arbiter.Core.Sql.Query qualified as Q

-- | Whether acking this job tees it into the archive (positive @archiveFor@).
archivesOnAck :: JobRead payload -> Bool
archivesOnAck = any (> 0) . archiveFor

-- | Ack a completed job. Deletes a childless job, suspends a parent whose children are
-- still running, and wakes a parent whose last child finished. A child's ack takes
-- the parent's advisory lock, and a finalizer's takes its own. Returns 1, or 0 for a job
-- gone, reclaimed or voided.
ackJob
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> JobRead payload
  -> m Int64
ackJob schemaName tableName = withDbTransaction . ackJobWith (mkAckStatements schemaName tableName)

-- | 'ackJob' storing the job's encoded result in the same transaction. A job that is not
-- acked stores nothing.
ackJobStoring
  :: (MonadArbiter m) => SchemaName -> TableName -> JobRead payload -> Maybe Value -> m Int64
ackJobStoring schemaName tableName job result = withDbTransaction $ do
  acked <- ackJobWith (mkAckStatements schemaName tableName) job
  when (acked > 0) $ storeAckedResult schemaName tableName (job, result)
  pure acked

-- | A table's ack statements, rendered once. A call binds only its parameters.
data AckStatements = AckStatements
  { ackSchema :: SchemaName
  , ackTable :: TableName
  , ackFor :: Bool -> Int64 -> Int64 -> Q.Query Int64
  -- ^ The ack, archiving or not, for a job id and claim token.
  , ackBatchFor :: Bool -> [Int64] -> [Int64] -> Q.Query Int64
  }

mkAckStatements :: SchemaName -> TableName -> AckStatements
mkAckStatements schemaName tableName =
  AckStatements
    { ackSchema = schemaName
    , ackTable = tableName
    , ackFor = \archiving -> if archiving then ackArchiving else ackPlain
    , ackBatchFor = \archiving -> if archiving then ackBatchArchiving else ackBatchPlain
    }
  where
    ackPlain = Tmpl.smartAckJobSQL schemaName tableName False
    ackArchiving = Tmpl.smartAckJobSQL schemaName tableName True
    ackBatchPlain = Tmpl.smartAckJobsBatchSQL schemaName tableName False
    ackBatchArchiving = Tmpl.smartAckJobsBatchSQL schemaName tableName True

-- | 'ackJob' inside the caller's transaction, over staged statements.
ackJobWith :: (MonadArbiter m) => AckStatements -> JobRead payload -> m Int64
ackJobWith statements job = do
  lockForAck statements [job]
  countOr0Prepared (ackFor statements (archivesOnAck job) (unJobId (primaryKey job)) (claimSeq job))

-- | Take the advisory locks of the jobs' parents and of the finalizers among them. A DLQ
-- retry under a finalizer holds its lock, and the ack then sees the restored child.
lockForAck :: (MonadArbiter m) => AckStatements -> [JobRead payload] -> m ()
lockForAck statements jobs =
  lockJobParents (ackSchema statements) (ackTable statements) $
    map (fmap unJobId . parentId) jobs <> [Just (unJobId (primaryKey job)) | job <- jobs, isRollup job]

-- | 'ackJob' over a batch in one statement, taking every advisory lock in one ordered
-- pass to serialize with concurrent sibling acks.
ackJobsBatch
  :: forall m payload
   . (MonadArbiter m)
  => SchemaName
  -> TableName
  -> [JobRead payload]
  -> m [Int64]
  -- ^ Ids acked (deleted or suspended). Gone or reclaimed jobs are absent.
ackJobsBatch schemaName tableName = withDbTransaction . ackJobsBatchWith (mkAckStatements schemaName tableName)

-- | 'ackJobsBatch' storing each acked job's encoded result in the same transaction.
ackJobsBatchStoring
  :: (MonadArbiter m) => SchemaName -> TableName -> [(JobRead payload, Maybe Value)] -> m [Int64]
ackJobsBatchStoring schemaName tableName pairs = withDbTransaction $ do
  acked <- ackJobsBatchWith (mkAckStatements schemaName tableName) (map fst pairs)
  let landed = Set.fromList acked
  storeAckedResults schemaName tableName (filter ((`Set.member` landed) . unJobId . primaryKey . fst) pairs)
  pure acked

-- | 'ackJobsBatch' inside the caller's transaction, over staged statements.
ackJobsBatchWith :: (MonadArbiter m) => AckStatements -> [JobRead payload] -> m [Int64]
ackJobsBatchWith _ [] = pure []
ackJobsBatchWith statements jobs = do
  lockForAck statements jobs
  MA.executeQueryPrepared
    (ackBatchFor statements (any archivesOnAck jobs) (map (unJobId . primaryKey) jobs) (map claimSeq jobs))

-- | Store an acked job's result for its parent rollup, or on its archive entry for an
-- archived root. 'Nothing' stores nothing. The archive entry exists only after the ack.
storeAckedResult :: (MonadArbiter m) => SchemaName -> TableName -> (JobRead payload, Maybe Value) -> m ()
storeAckedResult schemaName tableName =
  traverse_ (either storeChild storeRoot) . resultRow
  where
    storeChild (parent, child, result) = void $ insertResult schemaName tableName parent child result
    storeRoot (jobId, result) = void $ updateArchiveResult schemaName tableName jobId result

-- | 'storeAckedResult' over a batch. One statement stores the child results and one the
-- archived roots. A job named twice keeps its last result.
storeAckedResults :: (MonadArbiter m) => SchemaName -> TableName -> [(JobRead payload, Maybe Value)] -> m ()
storeAckedResults schemaName tableName pairs = do
  void $ insertResultsBatch schemaName tableName childRows
  void $ updateArchiveResultsBatch schemaName tableName rootRows
  where
    (childRows, rootRows) = partitionEithers (mapMaybe resultRow (Map.elems byId))
    byId = Map.fromList [(primaryKey job, pair) | pair@(job, _) <- pairs]

-- | Where a result goes: the results table for a child, the archive entry for an
-- archived root, nowhere otherwise.
resultRow :: (JobRead payload, Maybe Value) -> Maybe (Either (Int64, Int64, Value) (Int64, Value))
resultRow (job, mVal) = do
  val <- mVal
  case parentId job of
    Just pid -> Just (Left (unJobId pid, unJobId (primaryKey job), val))
    Nothing
      | archivesOnAck job -> Just (Right (unJobId (primaryKey job), val))
      | otherwise -> Nothing
