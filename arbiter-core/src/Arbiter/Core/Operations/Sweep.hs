-- | Maintenance passes over every queue of a schema.
module Arbiter.Core.Operations.Sweep
  ( sweepEachQueue
  , sweepQueues
  , sweepBounded
  ) where

import Data.Bifunctor (bimap, first)
import Data.Either (partitionEithers)
import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import UnliftIO (MonadUnliftIO, tryAny)

import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.Operations.Gates (setLocalStatementTimeout)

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

-- | Run a sweep on one queue at a time, each in its own transaction, with each statement bounded
-- by @limit@.
sweepBounded
  :: (MonadArbiter m)
  => NominalDiffTime
  -> (SchemaName -> [TableName] -> m (Int64, [(Text, Text)]))
  -> SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
sweepBounded limit sweep schemaName queues = do
  (swept, failures) <- sweepEachQueue bounded schemaName queues
  pure (sum [count | (_, (count, _)) <- swept], failures <> concat [failed | (_, (_, failed)) <- swept])
  where
    bounded schema queue = withDbTransaction (setLocalStatementTimeout limit *> sweep schema [queue])
