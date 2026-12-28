-- | Queue registration, pause state and retention.
module Arbiter.Core.Operations.Queues
  ( ensureQueue
  , setQueuePaused
  , setQueueDLQRetention
  , schemaQueues
  , getQueue
  , listQueues
  ) where

import Control.Monad (void)
import Data.Int (Int64)
import Data.Set qualified as Set
import Data.Text (Text)
import Data.Time (NominalDiffTime)

import Arbiter.Core.Codec (maxAge)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Queues (QueueRow)
import Arbiter.Core.Sql.Queues qualified as Tmpl

-- | Insert an @arbiter_queues@ row with defaults when absent.
ensureQueue
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> m Int64
ensureQueue schemaName queue =
  MA.executeStatement
    (Tmpl.ensureQueueSQL schemaName queue)

-- | Set the queue's @paused@ flag, creating the row if missing, and notify its workers.
setQueuePaused
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> Bool
  -> m Int64
setQueuePaused schemaName queue paused =
  countOr0 (Tmpl.setQueuePausedSQL schemaName queue paused)

-- | Set the age in seconds at which the reaper purges the queue's DLQ jobs, creating
-- the row if missing. 'Nothing' keeps them. A retention is at most 'maxAge'. One that rounds up to zero or
-- below fails the column's check constraint.
setQueueDLQRetention
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> Maybe NominalDiffTime
  -> m ()
setQueueDLQRetention schemaName queue retention =
  void (MA.executeStatement (Tmpl.setQueueDLQRetentionSQL schemaName queue (ceiling . min maxAge <$> retention)))

-- | The given queues and every queue migrated into the schema, keeping those whose
-- tables exist, in name order. Maintenance covers this set, whatever registry the
-- caller holds. A dropped queue still in the registry drops out.
schemaQueues
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m [TableName]
schemaQueues schemaName queues =
  Set.toAscList . Set.fromList <$> MA.executeQuery (Tmpl.existingQueuesSQL schemaName queues)

-- | Get the @arbiter_queues@ row for a single queue. 'Nothing' when absent.
getQueue
  :: (MonadArbiter m)
  => SchemaName
  -> Text
  -- ^ Queue name
  -> m (Maybe QueueRow)
getQueue schemaName queue =
  MA.queryMaybe (Tmpl.getQueueSQL schemaName queue)

-- | List all @arbiter_queues@ rows, ordered by queue name.
listQueues
  :: (MonadArbiter m)
  => SchemaName
  -> m [QueueRow]
listQueues schemaName =
  MA.executeQuery (Tmpl.listQueuesSQL schemaName)
