{-# LANGUAGE OverloadedStrings #-}

-- | Child results and the rollup state of a parent.
module Arbiter.Core.Operations.Results
  ( insertResult
  , insertResultsBatch
  , getResultsByParent
  , getDLQChildErrorsByParent
  , persistParentState
  , getParentStateSnapshot
  , ChildResultsRaw (..)
  , readChildResultsRaw
  , mergeRawChildResults
  , encodeChildResults
  ) where

import Control.Applicative ((<|>))
import Control.Monad (foldM, join)
import Data.Aeson (FromJSON (..), ToJSON (..), ToJSONKey, Value, object, withObject, (.:), (.=))
import Data.Int (Int64)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (fromMaybe, mapMaybe)
import Data.Text (Text)

import Arbiter.Core.Enum (showText)
import Arbiter.Core.Exceptions (throwParsing)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Json (decodeOrEmpty)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Sql.Tree qualified as Tmpl

-- | Upsert a child's result, keyed by @(parent_id, child_id)@. A second write replaces
-- the first. Its foreign key cascades on the parent's ack.
insertResult
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> Int64
  -- ^ Child job id
  -> Value
  -- ^ Encoded result value
  -> m Int64
insertResult schemaName tableName parentJobId childId result =
  MA.executeStatement
    (Tmpl.insertResultSQL schemaName tableName parentJobId childId result)

-- | 'insertResult' for several @(parent id, child id, result)@ rows in one statement.
-- Each row is an upsert.
insertResultsBatch
  :: (MonadArbiter m) => SchemaName -> TableName -> [(Int64, Int64, Value)] -> m Int64
insertResultsBatch _ _ [] = pure 0
insertResultsBatch schemaName tableName rows =
  let (parentIds, childIds, results) = unzip3 rows
   in MA.executeStatement
        (Tmpl.insertResultsBatchSQL schemaName tableName parentIds childIds results)

-- | A parent's child results, keyed by child id.
getResultsByParent
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m (Map Int64 Value)
getResultsByParent schemaName tableName parentJobId =
  Map.fromList <$> MA.executeQuery (Tmpl.getResultsByParentSQL schemaName tableName parentJobId)

-- | The last errors of a parent's children in the DLQ, keyed by child id. Children
-- with no recorded error are left out.
getDLQChildErrorsByParent
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m (Map Int64 Text)
getDLQChildErrorsByParent schemaName tableName parentJobId =
  Map.fromList . mapMaybe (\(jid, mErr) -> (jid,) <$> mErr)
    <$> MA.executeQuery (Tmpl.getDLQChildErrorsByParentSQL schemaName tableName parentJobId)

-- | Snapshot results into @parent_state@ before DLQ move.
persistParentState
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> Value
  -- ^ The pre-populated parent state to persist
  -> m Int64
persistParentState schemaName tableName jobId state =
  MA.executeStatement
    (Tmpl.persistParentStateSQL schemaName tableName jobId state)

-- | Read a job's raw @parent_state@ snapshot, which a DLQ-retried finalizer comes back
-- carrying.
getParentStateSnapshot
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Job id
  -> m (Maybe Value)
getParentStateSnapshot schemaName tableName jobId =
  join <$> MA.queryMaybe (Tmpl.getParentStateSnapshotSQL schemaName tableName jobId)

-- | A rollup finalizer's child results, DLQ errors and @parent_state@ snapshot.
data ChildResultsRaw = ChildResultsRaw
  { rawResults :: !(Map Int64 Value)
  -- ^ Results by child id
  , rawChildErrors :: !(Map Int64 Text)
  -- ^ DLQ errors by child id
  , rawSnapshot :: !(Maybe Value)
  , rawDLQErrors :: !(Map Int64 Text)
  -- ^ DLQ errors by DLQ row id
  }

-- | Read child results, DLQ errors, and the @parent_state@ snapshot for a rollup
-- finalizer in a single query.
readChildResultsRaw
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int64
  -- ^ Parent job id
  -> m ChildResultsRaw
readChildResultsRaw schemaName tableName parentJobId = do
  rows <- MA.executeQuery (Tmpl.readChildResultsSQL schemaName tableName parentJobId)
  foldM parseRow (ChildResultsRaw Map.empty Map.empty Nothing Map.empty) rows
  where
    parseRow !raw row = case row of
      ("r", Just cid, Just val, _, _) ->
        pure raw {rawResults = Map.insert cid val (rawResults raw)}
      ("e", Just jid, _, mErr, Just dlqPk) ->
        let err = fromMaybe "" mErr
         in pure
              raw
                { rawChildErrors = Map.insert jid err (rawChildErrors raw)
                , rawDLQErrors = Map.insert dlqPk err (rawDLQErrors raw)
                }
      ("s", _, Just val, _, _) ->
        pure raw {rawSnapshot = Just val}
      _ -> throwParsing $ "readChildResultsRaw: unexpected row: " <> showText row

-- | Merge DLQ errors, child results and the snapshot, left-biased in that order.
mergeRawChildResults :: ChildResultsRaw -> Map Int64 (Either Text Value)
mergeRawChildResults raw =
  Map.map Left (rawChildErrors raw)
    `Map.union` Map.map Right (rawResults raw)
    `Map.union` Map.map childOutcome (foldMap decodeOrEmpty (rawSnapshot raw))

-- | A child's entry in a @parent_state@ snapshot: @{"result": value}@, or @{"error": message}@
-- for a child in the DLQ.
newtype ChildOutcome = ChildOutcome {childOutcome :: Either Text Value}

instance ToJSON ChildOutcome where
  toJSON (ChildOutcome outcome) = object [either ("error" .=) ("result" .=) outcome]

instance FromJSON ChildOutcome where
  parseJSON = withObject "ChildOutcome" $ \obj ->
    ChildOutcome <$> (Left <$> obj .: "error" <|> Right <$> obj .: "result")

-- | Encode merged child results as a @parent_state@ snapshot, which 'mergeRawChildResults' reads.
encodeChildResults :: (ToJSONKey key) => Map key (Either Text Value) -> Value
encodeChildResults = toJSON . Map.map ChildOutcome
