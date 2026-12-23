-- | Reading, combining, and storing the results of a rollup job's children.
module Arbiter.Worker.Results
  ( childResults
  , mergedChildResults
  , mergeChildResults
  , evaluateJobResult
  , storeJobResult
  , storeEncodedResult
  , storeEncodedResults
  ) where

import Arbiter.Core.Job.DLQ (DLQId (..))
import Arbiter.Core.Job.Types (JobId (..), JobRead, parentId, primaryKey, queueName)
import Arbiter.Core.JobResult (EncodeJobResult, decodeJobResult, encodeJobResult)
import Arbiter.Core.MonadArbiter (MonadArbiter, ResultOf, getSchema)
import Arbiter.Core.Operations qualified as Ops
import Control.DeepSeq (force)
import Control.Exception (evaluate)
import Control.Monad (void)
import Control.Monad.IO.Class (MonadIO, liftIO)
import Data.Aeson (FromJSON, Value)
import Data.Either (partitionEithers)
import Data.Foldable (fold, foldMap', for_)
import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (mapMaybe)
import Data.Text (Text)

-- | A rollup parent's immediate child results, keyed by child id, and its DLQ
-- errors, keyed by DLQ row id for 'Arbiter.Core.Admin.retryFromDLQ'. A 'Left'
-- is a DLQ child's error or a decode failure.
childResults
  :: (FromJSON (ResultOf m payload), MonadArbiter m)
  => JobRead payload
  -> m (Map (JobId payload) (Either Text (ResultOf m payload)), Map (DLQId payload) Text)
childResults job = do
  schema <- getSchema
  raw <- Ops.readChildResultsRaw schema (queueName job) (unJobId (primaryKey job))
  pure
    ( Map.mapKeysMonotonic JobId (Map.map (>>= decodeJobResult) (Ops.mergeRawChildResults raw))
    , Map.mapKeysMonotonic DLQId (Ops.rawDLQErrors raw)
    )

-- | 'childResults' with successfully decoded values combined through 'Monoid'.
mergedChildResults
  :: ( FromJSON (ResultOf m payload)
     , MonadArbiter m
     , Monoid (ResultOf m payload)
     )
  => JobRead payload
  -> m (ResultOf m payload, Map (DLQId payload) Text)
mergedChildResults job = do
  (results, dlqFailures) <- childResults job
  pure (mergeChildResults results, dlqFailures)

-- | Combine successful child results. A 'Left' counts as 'mempty'.
mergeChildResults :: (Monoid a) => Map key (Either Text a) -> a
mergeChildResults = foldMap' fold

-- | Encode a result and evaluate it fully. An error inside it throws here, even when
-- the result is stored nowhere.
evaluateJobResult :: (EncodeJobResult result, MonadIO m) => result -> m (Maybe Value)
evaluateJobResult = liftIO . evaluate . force . encodeJobResult

-- | Store a job's result for its parent rollup. A root job's result goes on its
-- archive entry only when its 'Arbiter.Core.Job.Types.archiveFor' is positive.
-- The archive entry exists only after the job's ack.
storeJobResult
  :: (EncodeJobResult result, MonadArbiter m)
  => JobRead payload
  -> result
  -> m ()
storeJobResult job result = evaluateJobResult result >>= storeEncodedResult job

-- | 'storeJobResult' on an already-encoded result. 'Nothing' stores nothing.
storeEncodedResult
  :: (MonadArbiter m)
  => JobRead payload
  -> Maybe Value
  -> m ()
storeEncodedResult job mVal = do
  schemaName <- getSchema
  for_ (resultRow (job, mVal)) $
    either
      (\(pid, cid, val) -> void $ Ops.insertResult schemaName (queueName job) pid cid val)
      (\(cid, val) -> void $ Ops.updateArchiveResult schemaName (queueName job) cid val)

-- | 'storeEncodedResult' over a batch from one queue. One statement stores the
-- child results and one the archived roots.
storeEncodedResults
  :: (MonadArbiter m)
  => [(JobRead payload, Maybe Value)]
  -> m ()
storeEncodedResults [] = pure ()
storeEncodedResults pairs@((firstJob, _) : _) = do
  schemaName <- getSchema
  let (childRows, rootRows) = partitionEithers (mapMaybe resultRow pairs)
      queue = queueName firstJob
  void $ Ops.insertResultsBatch schemaName queue childRows
  void $ Ops.updateArchiveResultsBatch schemaName queue rootRows

-- | Where a result goes: the results table for a child, the archive entry for an
-- archived root, nowhere otherwise.
resultRow :: (JobRead payload, Maybe Value) -> Maybe (Either (Int64, Int64, Value) (Int64, Value))
resultRow (job, mVal) = do
  val <- mVal
  case parentId job of
    Just pid -> Just (Left (unJobId pid, unJobId (primaryKey job), val))
    Nothing
      | Ops.archivesOnAck job -> Just (Right (unJobId (primaryKey job), val))
      | otherwise -> Nothing
