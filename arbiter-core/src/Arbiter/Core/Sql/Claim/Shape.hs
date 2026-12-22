{-# LANGUAGE OverloadedStrings #-}

-- | What one claim statement is rendered from: its gates, tables and limits.
module Arbiter.Core.Sql.Claim.Shape
  ( ClaimAdmission (..)
  , isGated
  , ClaimShape (..)
  , claimShape
  , idsIn
  ) where

import Data.Text (Text)

import Arbiter.Core.Concurrency.Schema (arbiterConcurrencyPoliciesTable, arbiterConcurrencyTable)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueGroupsTable, jobQueueTable)
import Arbiter.Core.RateLimit.Schema (arbiterRateLimitPoliciesTable, arbiterRateLimitsTable)
import Arbiter.Core.SqlLiterals (intLiteral)

-- | Which admission filters the claim SQL renders. A payload type that declares
-- no policy of a kind gets no filter for it.
data ClaimAdmission = ClaimAdmission
  { admitRateLimited :: Bool
  -- ^ Render the rate-limit gate.
  , admitConcurrent :: Bool
  -- ^ Render the concurrency gate.
  }
  deriving stock (Eq, Show)

-- | Whether the claim renders a gate.
isGated :: ClaimAdmission -> Bool
isGated admission = admitConcurrent admission || admitRateLimited admission

-- | The gates, tables and limits of one claim. The tables and limits are SQL text.
data ClaimShape = ClaimShape
  { admission :: ClaimAdmission
  , batchSize :: Int
  , jobs :: Text
  -- ^ The queue's job table.
  , groups :: Text
  -- ^ The queue's group summaries.
  , buckets :: Text
  -- ^ The rate-limit buckets.
  , ratePolicies :: Text
  , keyCounts :: Text
  -- ^ The in-flight count of each concurrency key.
  , concPolicies :: Text
  , batchRows :: Text
  -- ^ The most jobs in one batch.
  , slotBudget :: Text
  -- ^ The most batches in one claim.
  , rowBudget :: Text
  -- ^ The most jobs in one claim, @batchRows * slotBudget@.
  , groupWindow :: Text
  -- ^ The most groups each group source locks.
  }

-- | The shape of a claim of at most @maxBatches@ batches of @size@ jobs.
claimShape :: SchemaName -> TableName -> ClaimAdmission -> Int -> Int -> ClaimShape
claimShape schemaName tableName gates size maxBatches =
  ClaimShape
    { admission = gates
    , batchSize = size
    , jobs = jobQueueTable schemaName tableName
    , groups = jobQueueGroupsTable schemaName tableName
    , buckets = arbiterRateLimitsTable schemaName
    , ratePolicies = arbiterRateLimitPoliciesTable schemaName
    , keyCounts = arbiterConcurrencyTable schemaName
    , concPolicies = arbiterConcurrencyPoliciesTable schemaName
    , batchRows = intLiteral size
    , slotBudget = intLiteral maxBatches
    , rowBudget = intLiteral (maxBatches * size)
    , groupWindow = intLiteral (maxBatches * overfetchFactor gates)
    }

-- | Group candidates fetched per batch of budget, ahead of the admission filters.
groupOverfetchFactor :: Int
groupOverfetchFactor = 10

-- | Group candidates fetched per batch of budget when no gate is rendered. A group whose
-- summary or head another transaction holds is skipped before the limit. After it, only a
-- group whose lease changed or whose lapsed lease is held drops out, which leaves the
-- claim short until the next one.
ungatedOverfetchFactor :: Int
ungatedOverfetchFactor = 1

-- | The overfetch factor for the gates a claim renders.
overfetchFactor :: ClaimAdmission -> Int
overfetchFactor gates
  | isGated gates = groupOverfetchFactor
  | otherwise = ungatedOverfetchFactor

-- | Keeps @alias@'s scan on the primary key, bounded by the ids in @source@.
idsIn :: Text -> Text -> Text
idsIn alias source = alias <> ".id = ANY(ARRAY(SELECT id FROM " <> source <> "))"
