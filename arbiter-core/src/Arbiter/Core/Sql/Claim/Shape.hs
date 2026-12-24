{-# LANGUAGE OverloadedStrings #-}

-- | What one claim statement is rendered from: its gates, tables and limits.
module Arbiter.Core.Sql.Claim.Shape
  ( ClaimAdmission (..)
  , isGated
  , ClaimShape (..)
  , claimShape
  , maxClaimLocks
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
  , reservesJobs :: Bool
  -- ^ Whether the claim reserves its ungrouped jobs. See 'maxClaimLocks'.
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
    , reservesJobs = 2 * maxBatches * size <= maxClaimLocks
    }

-- | The most ungrouped jobs that one claim can reserve. Each one takes a place in the lock
-- table that all connections share, and a full table fails any of them. A claim can fill its
-- budget from the ready jobs and again from the due jobs, so it needs twice its budget. A claim
-- that needs more reserves no ungrouped jobs, and can come back short beside another claim. A
-- group takes one place for all of its jobs, so a claim always reserves its groups.
maxClaimLocks :: Int
maxClaimLocks = 1000

-- | Keeps @alias@'s scan on the primary key, bounded by the ids in @source@.
idsIn :: Text -> Text -> Text
idsIn alias source = alias <> ".id = ANY(ARRAY(SELECT id FROM " <> source <> "))"
