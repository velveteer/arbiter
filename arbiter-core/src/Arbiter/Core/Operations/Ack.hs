-- | Acks, single and batched.
module Arbiter.Core.Operations.Ack
  ( archivesOnAck
  , ackJob
  , AckStatements (..)
  , mkAckStatements
  , ackJobWith
  , ackJobsBatch
  , ackJobsBatchWith
  ) where

import Data.Int (Int64)

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobId (..), JobRead, archiveFor, claimSeq, isRollup, parentId, primaryKey)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0Prepared, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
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

-- | 'ackJobsBatch' inside the caller's transaction, over staged statements.
ackJobsBatchWith :: (MonadArbiter m) => AckStatements -> [JobRead payload] -> m [Int64]
ackJobsBatchWith _ [] = pure []
ackJobsBatchWith statements jobs = do
  lockForAck statements jobs
  MA.executeQueryPrepared
    (ackBatchFor statements (any archivesOnAck jobs) (map (unJobId . primaryKey) jobs) (map claimSeq jobs))
