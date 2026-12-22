-- | Concurrency keys and policies.
module Arbiter.Core.Operations.Concurrency
  ( updateConcurrencyPolicyOverrides
  , listConcurrencyPolicies
  , getConcurrencyPolicy
  , concurrencyPolicyExists
  , listConcurrencyKeys
  , pruneConcurrencyKeys
  , reconcileConcurrencyCounts
  , reconcileConcurrencyCountsIfStale
  , reconcileAndPruneConcurrency
  ) where

import Data.Int (Int64)
import Data.Text (Text)

import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyUpdate (..), ConcurrencyPolicyView)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Sql.Concurrency qualified as Tmpl

-- | Apply a concurrency policy's override-limit patch (retunes every key under the prefix).
-- Returns rows affected.
updateConcurrencyPolicyOverrides :: (MonadArbiter m) => SchemaName -> Text -> ConcurrencyPolicyUpdate -> m Int64
updateConcurrencyPolicyOverrides schemaName prefix ConcurrencyPolicyUpdate {patchLimit = mLim} =
  MA.executeStatement
    (Tmpl.updateConcurrencyPolicyOverridesSQL schemaName mLim prefix)

-- | List every concurrency policy with its default/override limit and live key and
-- in-flight aggregates.
listConcurrencyPolicies :: (MonadArbiter m) => SchemaName -> m [ConcurrencyPolicyView]
listConcurrencyPolicies schemaName =
  MA.executeQuery (Tmpl.concurrencyPoliciesSQL schemaName Nothing)

-- | One prefix's concurrency policy view with live aggregates. 'Nothing' when the
-- prefix has no policy.
getConcurrencyPolicy :: (MonadArbiter m) => SchemaName -> Text -> m (Maybe ConcurrencyPolicyView)
getConcurrencyPolicy schemaName prefix =
  MA.queryMaybe (Tmpl.concurrencyPoliciesSQL schemaName (Just prefix))

-- | Whether a concurrency policy exists for a prefix.
concurrencyPolicyExists :: (MonadArbiter m) => SchemaName -> Text -> m Bool
concurrencyPolicyExists schemaName prefix =
  MA.queryAny (Tmpl.concurrencyPolicyExistsSQL schemaName prefix)

-- | List a prefix's keys with effective cap and fill fraction, paginated.
listConcurrencyKeys :: (MonadArbiter m) => SchemaName -> Text -> Int -> Int -> m [ConcurrencyKeyView]
listConcurrencyKeys schemaName prefix limit offset =
  MA.executeQuery
    (Tmpl.listConcurrencyKeysSQL schemaName prefix (fromIntegral limit) (fromIntegral offset))

-- | Delete drained concurrency rows with no live job across the given tables. Returns
-- the number pruned. A key whose advisory try-lock is contended is skipped until the next pass.
pruneConcurrencyKeys :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
pruneConcurrencyKeys _ [] = pure 0
pruneConcurrencyKeys schemaName tableNames = withDbTransaction $ do
  dead <- MA.executeQuery (Tmpl.lockDeadConcurrencyKeysSQL schemaName tableNames)
  locked <- if null dead then pure [] else MA.executeQuery (Tmpl.tryLockDeadConcurrencyAdvisorySQL dead)
  if null locked
    then pure 0
    else MA.executeStatement (Tmpl.pruneLockedConcurrencyKeysSQL schemaName tableNames locked)

-- | Lock the count rows, then recount those keys under the lock. A key seeded after
-- the lock pass is left to its triggers. Seeds a count row for a live key that has none.
-- Returns the rows repaired.
reconcileConcurrencyCounts :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCounts _ [] = pure 0
reconcileConcurrencyCounts schemaName tableNames = withDbTransaction $ do
  held <- MA.executeQuery (Tmpl.lockConcurrencyCountsSQL schemaName)
  countOr0 (Tmpl.reconcileConcurrencyCountsSQL schemaName tableNames held)

-- | Rebuild the counts when a crash truncated the UNLOGGED table, skipped when no
-- concurrency policy exists. Returns the rows it repaired.
reconcileConcurrencyCountsIfStale :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCountsIfStale _ [] = pure 0
reconcileConcurrencyCountsIfStale schemaName tableNames = do
  hasPolicies <- MA.queryAny (Tmpl.concurrencyHasAnyPolicySQL schemaName)
  stale <-
    if hasPolicies then MA.queryAny (Tmpl.concurrencyCountsStaleSQL schemaName tableNames) else pure False
  if stale then reconcileConcurrencyCounts schemaName tableNames else pure 0

-- | Reconcile then prune, skipped when no concurrency key exists. Returns
-- the rows repaired and pruned.
reconcileAndPruneConcurrency :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileAndPruneConcurrency schemaName tableNames = do
  hasKeys <- MA.queryAny (Tmpl.concurrencyHasAnyKeySQL schemaName)
  if hasKeys
    then
      (+)
        <$> reconcileConcurrencyCounts schemaName tableNames
        <*> pruneConcurrencyKeys schemaName tableNames
    else pure 0
