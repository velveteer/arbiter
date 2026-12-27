-- | Maintenance passes over every queue of a schema.
module Arbiter.Core.Operations.Sweep
  ( sweepEachQueue
  , sweepQueues
  ) where

import Data.Bifunctor (bimap, first)
import Data.Either (partitionEithers)
import Data.Int (Int64)
import Data.Text (Text)
import UnliftIO (MonadUnliftIO, tryAny)

import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)

-- | Run a per-queue sweep over every queue, returning what each one swept and the
-- queues whose sweep threw, with what they threw.
sweepEachQueue
  :: (MonadUnliftIO m)
  => (SchemaName -> TableName -> m a)
  -> SchemaName
  -> [TableName]
  -> m ([(TableName, a)], [(Text, Text)])
sweepEachQueue sweepOne schemaName queues = do
  (failures, swept) <- partitionEithers <$> traverse run queues
  pure (swept, failures)
  where
    run queue = bimap ((queue,) . displayEx) (queue,) <$> tryAny (sweepOne schemaName queue)

-- | 'sweepEachQueue' for a sweep reporting the rows it touched, totalled. Each queue runs
-- in its own transaction, or in a savepoint inside the caller's, so a failure leaves the
-- rest.
sweepQueues
  :: (MonadArbiter m)
  => (SchemaName -> TableName -> m Int64)
  -> SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepQueues sweepOne schemaName queues =
  first (sum . map snd) <$> sweepEachQueue inTransaction schemaName queues
  where
    inTransaction schema queue = withDbTransaction (sweepOne schema queue)
