{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}

-- | Rate-limit buckets and policies.
module Arbiter.Core.Operations.RateLimit
  ( addRateLimitTokens
  , seedRateLimitBucket
  , withoutLockWait
  , pruneRateLimitBuckets
  , resetRateLimitBuckets
  , wakeThrottledJobs
  , listRateLimitPolicies
  , getRateLimitPolicy
  , rateLimitPolicyExists
  , listRateLimitBuckets
  , updateRateLimitPolicyOverrides
  ) where

import Control.Monad (join, void)
import Data.Foldable (traverse_)
import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (NominalDiffTime)

import Arbiter.Core.Exceptions (throwInternal)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Rows (queryOne)
import Arbiter.Core.RateLimit.Spec (RateLimitKey (..), policyRangeError, rateLimitKeyText)
import Arbiter.Core.RateLimit.Stats (RateLimitBucketView, RateLimitPolicyUpdate (..), RateLimitPolicyView)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.RateLimit qualified as Tmpl

-- | Add tokens to a key's bucket, clamped to @[0, max]@. A no-op without a bucket or a
-- policy. For operator top-ups and manually-refilled policies.
addRateLimitTokens :: (MonadArbiter m) => SchemaName -> RateLimitKey -> Double -> m ()
addRateLimitTokens schemaName key amount =
  void $
    MA.executeStatement
      (Tmpl.addRateLimitTokensSQL schemaName (rlkPrefix key) (rateLimitKeyText key) amount)

-- | Create a key's bucket at full if it has none. A no-op without a policy.
seedRateLimitBucket :: (MonadArbiter m) => SchemaName -> RateLimitKey -> m ()
seedRateLimitBucket schemaName key =
  void $
    MA.executeStatement
      (Tmpl.seedRateLimitBucketsSQL schemaName [(rateLimitKeyText key, rlkPrefix key)])

-- | Run work that fails instead of waiting for another transaction. Run it in a transaction or
-- savepoint of its own. The caller's @lock_timeout@ is put back after the work.
withoutLockWait :: (MonadArbiter m) => m a -> m a
withoutLockWait work = do
  previous <- queryOne "withoutLockWait" [sql|SELECT current_setting('lock_timeout') AS @{setting :: CText}|]
  setLocalLockTimeout shortestLockTimeout
  result <- work
  result <$ setLocalLockTimeout previous

-- | Set the @lock_timeout@ of the current transaction.
setLocalLockTimeout :: (MonadArbiter m) => Text -> m ()
setLocalLockTimeout setting =
  void $
    MA.executeQuery
      [sql|SELECT set_config('lock_timeout', #{setting :: CText}, true) AS @{set_config :: CText}|]

-- | The shortest @lock_timeout@ Postgres takes. Zero waits without bound.
shortestLockTimeout :: Text
shortestLockTimeout = "1ms"

-- | Delete full, idle rate-limit buckets whose key has no live job in the given queue tables.
-- Returns the number pruned.
pruneRateLimitBuckets :: (MonadArbiter m) => SchemaName -> [TableName] -> NominalDiffTime -> m Int64
pruneRateLimitBuckets _ [] _ = pure 0
pruneRateLimitBuckets schemaName tableNames idle =
  MA.executeStatement
    (Tmpl.pruneRateLimitBucketsSQL schemaName tableNames (realToFrac idle))

-- | Refill every bucket under a prefix to full. Returns the number refilled.
resetRateLimitBuckets :: (MonadArbiter m) => SchemaName -> Text -> m Int64
resetRateLimitBuckets schemaName prefix =
  MA.executeStatement
    (Tmpl.resetRateLimitBucketsSQL schemaName prefix)

-- | Make a prefix's throttled jobs, or one key's, claimable again across the given queue
-- tables, in one statement. Returns the number woken.
wakeThrottledJobs :: (MonadArbiter m) => SchemaName -> [TableName] -> Text -> Maybe RateLimitKey -> m Int64
wakeThrottledJobs _ [] _ _ = pure 0
wakeThrottledJobs schemaName tableNames prefix mKey =
  queryOne "wakeThrottledJobs" (Tmpl.wakeThrottledJobsSQL schemaName tableNames prefix (rateLimitKeyText <$> mKey))

-- | List every policy with its default/override params, bucket aggregates, and
-- live throttled count across the given queue tables.
listRateLimitPolicies :: (MonadArbiter m) => SchemaName -> [TableName] -> m [RateLimitPolicyView]
listRateLimitPolicies schemaName tableNames =
  MA.executeQuery (Tmpl.rateLimitPoliciesSQL schemaName tableNames Nothing)

-- | One prefix's policy view with bucket aggregates and live throttled count.
getRateLimitPolicy :: (MonadArbiter m) => SchemaName -> [TableName] -> Text -> m (Maybe RateLimitPolicyView)
getRateLimitPolicy schemaName tableNames prefix =
  MA.queryMaybe (Tmpl.rateLimitPoliciesSQL schemaName tableNames (Just prefix))

-- | Whether a rate-limit policy exists for a prefix.
rateLimitPolicyExists :: (MonadArbiter m) => SchemaName -> Text -> m Bool
rateLimitPolicyExists schemaName prefix =
  MA.queryAny (Tmpl.rateLimitPolicyExistsSQL schemaName prefix)

-- | List a prefix's buckets with effective max and fill fraction, paginated.
listRateLimitBuckets :: (MonadArbiter m) => SchemaName -> Text -> Int -> Int -> m [RateLimitBucketView]
listRateLimitBuckets schemaName prefix limit offset =
  MA.executeQuery
    (Tmpl.listRateLimitBucketsSQL schemaName prefix (fromIntegral limit) (fromIntegral offset))

-- | Set or clear a policy's override params. Returns rows affected (0 if absent). Throws
-- 'Arbiter.Core.Exceptions.InternalException' for a value out of range.
updateRateLimitPolicyOverrides :: (MonadArbiter m) => SchemaName -> Text -> RateLimitPolicyUpdate -> m Int64
updateRateLimitPolicyOverrides schemaName prefix RateLimitPolicyUpdate {patchMaxTokens = mMax, patchRefillAmount = mRefill, patchIntervalSeconds = mInterval} = do
  traverse_ (throwInternal . ("rate-limit override " <>)) (policyRangeError (join mMax) (join mRefill) (join mInterval))
  MA.executeStatement
    (Tmpl.updateRateLimitPolicyOverridesSQL schemaName mMax mRefill mInterval prefix)
