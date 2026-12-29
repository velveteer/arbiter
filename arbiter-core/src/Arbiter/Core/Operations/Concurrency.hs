-- | Concurrency keys and policies.
module Arbiter.Core.Operations.Concurrency
  ( updateConcurrencyPolicyOverrides
  , listConcurrencyPolicies
  , getConcurrencyPolicy
  , concurrencyPolicyExists
  , listConcurrencyKeys
  , pruneConcurrencyKeys
  , pruneConcurrencyKeysBounded
  , reconcileConcurrencyCounts
  , recreateConcurrencyCount
  , awaitOpenAcks
  , reconcileConcurrencyCountsIfKeyed
  , reconcileConcurrencyCountsIfKeyedBounded
  , reconcileConcurrencyCountsIfStale
  , reconcileConcurrencyCountsIfStaleBounded
  , reconcileAndPruneConcurrency
  ) where

import Control.Monad (unless, void)
import Data.Foldable (for_)
import Data.Int (Int64)
import Data.List (genericLength)
import Data.Maybe (listToMaybe)
import Data.Text (Text)
import Data.Time (NominalDiffTime)

import Arbiter.Core.Concurrency.Spec (ConcurrencyKey, concurrencyKeyText)
import Arbiter.Core.Concurrency.Stats (ConcurrencyKeyView, ConcurrencyPolicyUpdate (..), ConcurrencyPolicyView)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, countOr0, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Gates (setLocalStatementTimeout)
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
-- the number pruned. A job that an open transaction enqueues is not seen. Its key loses its row,
-- and the claim that finds the job reports the key as unseeded.
-- Each batch of 'pruneBatchSize' keys has its own transaction. In a caller's transaction, the
-- locks of every batch are held until the caller commits.
pruneConcurrencyKeys :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
pruneConcurrencyKeys = pruneConcurrencyKeysAfter (pure ())

-- | 'pruneConcurrencyKeys' with each statement bounded by a limit.
pruneConcurrencyKeysBounded :: (MonadArbiter m) => NominalDiffTime -> SchemaName -> [TableName] -> m Int64
pruneConcurrencyKeysBounded = pruneConcurrencyKeysAfter . setLocalStatementTimeout

-- | 'pruneConcurrencyKeys' with an action that starts each batch's transaction.
pruneConcurrencyKeysAfter :: forall m. (MonadArbiter m) => m () -> SchemaName -> [TableName] -> m Int64
pruneConcurrencyKeysAfter _ _ [] = pure 0
pruneConcurrencyKeysAfter begin schemaName tableNames = go 0 Nothing
  where
    go :: Int64 -> Maybe Text -> m Int64
    go total cursor = do
      (dead, pruned) <- withDbTransaction (begin *> pruneBatch cursor)
      let total' = total + pruned
      if length dead < pruneBatchSize then pure total' else go total' (listToMaybe (reverse dead))

    pruneBatch :: Maybe Text -> m ([Text], Int64)
    pruneBatch cursor = do
      dead <- MA.executeQuery (Tmpl.lockDeadConcurrencyKeysSQL schemaName tableNames cursor (fromIntegral pruneBatchSize))
      (dead,)
        <$> if null dead
          then pure 0
          else MA.executeStatement (Tmpl.pruneLockedConcurrencyKeysSQL schemaName tableNames dead)

-- | The dead keys one prune transaction takes. A claim passes over a locked count row, so a
-- batch bounds how long a key that comes back has to wait.
pruneBatchSize :: Int
pruneBatchSize = 1000

-- | Create the count row of a live key that has none, then lock the count rows and recount
-- those keys under the lock. A key seeded after the lock pass is left to its triggers. Each
-- step has its own transaction, because the first can wait for an open transaction that
-- inserted the same key. Between them it waits for each open ack of a created key. Such an ack
-- can miss the new row, and the recount then leaves its job out. Returns the rows created and
-- repaired.
reconcileConcurrencyCounts :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCounts = reconcileAfter (pure ())

-- | 'reconcileConcurrencyCounts' with an action that starts each transaction.
reconcileAfter :: (MonadArbiter m) => m () -> SchemaName -> [TableName] -> m Int64
reconcileAfter _ _ [] = pure 0
reconcileAfter begin schemaName tableNames = do
  created <- withDbTransaction (begin *> create)
  unless (null created) $ awaitOpenAcks begin schemaName tableNames created
  repaired <- withDbTransaction (begin *> recount)
  pure (genericLength created + repaired)
  where
    create = MA.executeQuery (Tmpl.recreateConcurrencyCountsSQL schemaName tableNames Nothing)
    recount = do
      held <- MA.executeQuery (Tmpl.lockConcurrencyCountsSQL schemaName)
      countOr0 (Tmpl.reconcileConcurrencyCountsSQL schemaName tableNames held)

-- | Wait for each open ack of the keys' claimed jobs. Each wait has its own transaction, started
-- by the given action, and locks one job, so the other jobs can renew their leases.
awaitOpenAcks :: (MonadArbiter m) => m () -> SchemaName -> [TableName] -> [Text] -> m ()
awaitOpenAcks begin schemaName tableNames keys =
  for_ tableNames $ \tableName -> do
    claimed <- withDbTransaction (begin *> MA.executeQuery (Tmpl.claimedOfKeysSQL schemaName tableName keys))
    for_ claimed $ \jobId ->
      withDbTransaction (begin *> MA.executeQuery (Tmpl.lockClaimedJobSQL schemaName tableName jobId))

-- | Create the count row of one live key that has none, from its jobs in the given tables. Run it
-- in a transaction. It locks the claimed jobs first, because an ack that is open when the row is
-- created does not change the count.
recreateConcurrencyCount :: (MonadArbiter m) => SchemaName -> [TableName] -> ConcurrencyKey -> m ()
recreateConcurrencyCount schemaName tableNames key = do
  for_ tableNames $ \tableName -> MA.executeQuery (Tmpl.lockClaimedOfKeysSQL schemaName tableName [keyText])
  void (MA.executeQuery (Tmpl.recreateConcurrencyCountsSQL schemaName tableNames (Just keyText)))
  where
    keyText = concurrencyKeyText key

-- | Rebuild the counts when a crash truncated the UNLOGGED table, skipped when no
-- concurrency policy exists. Returns the rows it repaired.
reconcileConcurrencyCountsIfStale :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCountsIfStale = reconcileIfStaleAfter (pure ())

-- | 'reconcileConcurrencyCountsIfStale' with each statement bounded by a limit.
reconcileConcurrencyCountsIfStaleBounded :: (MonadArbiter m) => NominalDiffTime -> SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCountsIfStaleBounded = reconcileIfStaleAfter . setLocalStatementTimeout

-- | 'reconcileConcurrencyCountsIfStale' with an action that starts each transaction.
reconcileIfStaleAfter :: (MonadArbiter m) => m () -> SchemaName -> [TableName] -> m Int64
reconcileIfStaleAfter _ _ [] = pure 0
reconcileIfStaleAfter begin schemaName tableNames = do
  stale <- withDbTransaction $ do
    begin
    hasPolicies <- MA.queryAny (Tmpl.concurrencyHasAnyPolicySQL schemaName)
    if hasPolicies then MA.queryAny (Tmpl.concurrencyCountsStaleSQL schemaName tableNames) else pure False
  if stale then reconcileAfter begin schemaName tableNames else pure 0

-- | 'reconcileConcurrencyCounts', skipped when no concurrency key exists.
reconcileConcurrencyCountsIfKeyed :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCountsIfKeyed = reconcileIfKeyedAfter (pure ())

-- | 'reconcileConcurrencyCountsIfKeyed' with each statement bounded by a limit.
reconcileConcurrencyCountsIfKeyedBounded :: (MonadArbiter m) => NominalDiffTime -> SchemaName -> [TableName] -> m Int64
reconcileConcurrencyCountsIfKeyedBounded = reconcileIfKeyedAfter . setLocalStatementTimeout

-- | 'reconcileConcurrencyCountsIfKeyed' with an action that starts each transaction.
reconcileIfKeyedAfter :: (MonadArbiter m) => m () -> SchemaName -> [TableName] -> m Int64
reconcileIfKeyedAfter begin schemaName tableNames = do
  hasKeys <- withDbTransaction (begin *> MA.queryAny (Tmpl.concurrencyHasAnyKeySQL schemaName))
  if hasKeys then reconcileAfter begin schemaName tableNames else pure 0

-- | Reconcile then prune. Returns the rows repaired and pruned.
reconcileAndPruneConcurrency :: (MonadArbiter m) => SchemaName -> [TableName] -> m Int64
reconcileAndPruneConcurrency schemaName tableNames =
  (+)
    <$> reconcileConcurrencyCountsIfKeyed schemaName tableNames
    <*> pruneConcurrencyKeys schemaName tableNames
