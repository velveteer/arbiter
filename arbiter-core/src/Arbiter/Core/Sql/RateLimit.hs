{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Rate-limit SQL templates.
module Arbiter.Core.Sql.RateLimit
  ( defaultThrottleWaitSeconds
  , addRateLimitTokensSQL
  , seedRateLimitBucketSQL
  , seedRateLimitBucketsSQL
  , pruneRateLimitBucketsSQL
  , resetRateLimitBucketsSQL
  , wakeThrottledJobsSQL
  , wakeThrottledJobsForKeySQL
  , refillTimeExpr
  , refilledExpr
  , refilledBucketTokens
  , rateLimitPoliciesSQL
  , rateLimitPolicyExistsSQL
  , listRateLimitBucketsSQL
  , updateRateLimitPolicyOverridesSQL
  ) where

import Control.Monad (join)
import Data.Int (Int64)
import Data.Maybe (isJust)
import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Admission (effectivePolicyCol)
import Arbiter.Core.Codec (rateLimitBucketCodec, rateLimitPolicyViewCodec)
import Arbiter.Core.Enum (showText)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueTable)
import Arbiter.Core.RateLimit.Schema (arbiterRateLimitPoliciesTable, arbiterRateLimitsTable, bucketSeedInsert)
import Arbiter.Core.RateLimit.Stats (RateLimitBucketView, RateLimitPolicyView)
import Arbiter.Core.Sql.Jobs (throttledPredicateSQL, unionAllOverQueueTables)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, rows, sepBy)
import Arbiter.Core.SqlLiterals (textLiteral)

-- | Deny-path wait (seconds) when no refill interval yields a real wait.
defaultThrottleWaitSeconds :: Double
defaultThrottleWaitSeconds = 0.5

-- | Add @amount@ to a key's refilled bucket, clamped to @[0, max]@. A no-op without a bucket
-- or a policy.
addRateLimitTokensSQL :: SchemaName -> Text -> Text -> Double -> Query ()
addRateLimitTokensSQL schemaName prefix key amount =
  let buckets = arbiterRateLimitsTable schemaName
      policies = arbiterRateLimitPoliciesTable schemaName
      refillTime = refillTimeExpr "bucket"
      effMax = effectivePolicyCol "policy" "max_tokens"
   in [sql|
        WITH input AS (SELECT #{amount :: CFloat8}::float8 AS amount)
        UPDATE ${buckets} bucket
        SET tokens = GREATEST(0, LEAST(${effMax}, ${refilledBucketTokens} + input.amount)), last_refill = ${refillTime}
        FROM ${policies} policy, input
        WHERE policy.prefix_id = #{prefix :: CText} AND bucket.rate_limit_key = #{key :: CText}
      |]

-- | Create a key's bucket at full if it has none. A no-op without a policy.
seedRateLimitBucketSQL :: SchemaName -> Text -> Text -> Query ()
seedRateLimitBucketSQL schemaName prefix key =
  let buckets = arbiterRateLimitsTable schemaName
      policies = arbiterRateLimitPoliciesTable schemaName
      effMax = effectivePolicyCol "policy" "max_tokens"
   in [sql|
        INSERT INTO ${buckets} (rate_limit_key, policy_prefix, tokens, last_refill)
        SELECT #{key :: CText}, policy.prefix_id, ${effMax}, NOW()
        FROM ${policies} policy
        WHERE policy.prefix_id = #{prefix :: CText}
        ON CONFLICT (rate_limit_key) DO NOTHING
      |]

-- | Create a full bucket for each missing key of the given @(key, prefix)@ pairs, in key
-- order. A prefix without a policy gets none.
seedRateLimitBucketsSQL :: SchemaName -> [(Text, Text)] -> Query ()
seedRateLimitBucketsSQL schemaName pairs =
  let (keys, prefixes) = unzip pairs
      seed = bucketSeedInsert (arbiterRateLimitsTable schemaName) (arbiterRateLimitPoliciesTable schemaName) "seeds n" "TRUE"
   in [sql|
        WITH seeds (rate_limit_key, rate_limit_prefix) AS (
          SELECT * FROM unnest(#{keys :: [CText]}::text[], #{prefixes :: [CText]}::text[])
        )
        ${seed}
      |]

-- | Delete idle buckets that have refilled to max.
pruneRateLimitBucketsSQL :: SchemaName -> Double -> Query ()
pruneRateLimitBucketsSQL schemaName idleSeconds =
  let buckets = arbiterRateLimitsTable schemaName
      policies = arbiterRateLimitPoliciesTable schemaName
      effMax = effectivePolicyCol "policy" "max_tokens"
   in [sql|
        DELETE FROM ${buckets} bucket
        USING ${policies} policy
        WHERE policy.prefix_id = bucket.policy_prefix
          AND bucket.last_refill < NOW() - (#{idleSeconds :: CFloat8}::float8 * interval '1 second')
          AND ${refilledBucketTokens} >= ${effMax}
      |]

-- | Refill a prefix's buckets to full. The fixed-window reset, which also wakes jobs,
-- is 'Arbiter.Core.HighLevel.resetRateLimitBuckets'.
resetRateLimitBucketsSQL :: SchemaName -> Text -> Query ()
resetRateLimitBucketsSQL schemaName prefix =
  let buckets = arbiterRateLimitsTable schemaName
      policies = arbiterRateLimitPoliciesTable schemaName
      effMax = effectivePolicyCol "policy" "max_tokens"
      refillTime = refillTimeExpr "bucket"
   in [sql|
        UPDATE ${buckets} bucket
        SET tokens = ${effMax}, last_refill = ${refillTime}
        FROM ${policies} policy
        WHERE policy.prefix_id = bucket.policy_prefix AND bucket.policy_prefix = #{prefix :: CText}
      |]

-- | Clear the rate-limit deferral on a prefix's throttled jobs. One statement over
-- all given queue tables.
wakeThrottledJobsSQL :: SchemaName -> [TableName] -> Text -> Query Int64
wakeThrottledJobsSQL schemaName tableNames prefix =
  wakeThrottledAcrossSQL [wakeThrottledBody schemaName tableName prefix mempty | tableName <- tableNames]

-- | Like 'wakeThrottledJobsSQL' but for one key, after a top-up.
wakeThrottledJobsForKeySQL :: SchemaName -> [TableName] -> Text -> Text -> Query Int64
wakeThrottledJobsForKeySQL schemaName tableNames prefix key =
  wakeThrottledAcrossSQL
    [wakeThrottledBody schemaName tableName prefix [sql|AND rate_limit_key = #{key :: CText}|] | tableName <- tableNames]

-- | One wake UPDATE CTE per queue table, summed.
wakeThrottledAcrossSQL :: [Query ()] -> Query Int64
wakeThrottledAcrossSQL bodies =
  let named = [("wake_" <> showText index, body) | (index, body) <- zip [0 :: Int ..] bodies]
      wakeCtes = sepBy ", " [[sql|${cteName} AS (${body})|] | (cteName, body) <- named]
      total = T.intercalate " + " [[text|(SELECT COUNT(*) FROM ${cteName})|] | (cteName, _) <- named]
   in [sql|WITH ${wakeCtes} SELECT (${total})::int8 AS @{count :: CInt8}|]

-- | Shared wake UPDATE for a prefix, optionally narrowed by @keyFrag@ (e.g. one key). Locks
-- its rows in descending id order.
wakeThrottledBody :: SchemaName -> TableName -> Text -> Query () -> Query ()
wakeThrottledBody schemaName tableName prefix keyFrag =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        WITH locked AS (
          SELECT id FROM ${tbl}
          WHERE rate_limit_prefix = #{prefix :: CText}
            ${keyFrag}
            AND ${throttledPredicateSQL} AND NOT suspended
          ORDER BY id DESC
          FOR UPDATE
        )
        UPDATE ${tbl}
        SET not_visible_until = NOW(), throttled_until = NULL, updated_at = NOW()
        WHERE id IN (SELECT id FROM locked)
        RETURNING 1
      |]

-- | The refill time to store with a bucket's new token count, for the bucket at an alias.
-- @NOW()@ is the start of the transaction, and another transaction can have refilled the bucket
-- after that. The time never moves back, because the bucket would accrue the same tokens again.
refillTimeExpr :: Text -> Text
refillTimeExpr alias = "GREATEST(" <> alias <> ".last_refill, NOW())"

-- | Tokens accrued since @lastRefill@ at @refill@ per @interval@ seconds, and 0 for a time after
-- @NOW()@. Arguments are SQL expressions.
accruedTokensExpr :: Text -> Text -> Text -> Text
accruedTokensExpr lastRefill refill interval =
  [text|COALESCE(GREATEST(EXTRACT(EPOCH FROM (NOW() - ${lastRefill})), 0) / NULLIF(${interval}, 0) * ${refill}, 0)|]

-- | A bucket's lazily-refilled token count, capped at @maxTokens@. Arguments are SQL
-- expressions.
refilledExpr :: Text -> Text -> Text -> Text -> Text -> Text
refilledExpr maxTokens tokens lastRefill refill interval =
  let accrued = accruedTokensExpr lastRefill refill interval
   in [text|LEAST(${maxTokens}, ${tokens} + ${accrued})|]

-- | The lazily-refilled token count of the bucket at alias @bucket@ under the policy
-- at alias @policy@.
refilledBucketTokens :: Text
refilledBucketTokens =
  refilledExpr
    (effectivePolicyCol "policy" "max_tokens")
    "bucket.tokens"
    "bucket.last_refill"
    (effectivePolicyCol "policy" "refill_amount")
    (effectivePolicyCol "policy" "interval")

-- | Whether a rate-limit policy exists for a prefix.
rateLimitPolicyExistsSQL :: SchemaName -> Text -> Query Bool
rateLimitPolicyExistsSQL schemaName prefix =
  let tbl = arbiterRateLimitPoliciesTable schemaName
   in [sql|SELECT EXISTS (SELECT 1 FROM ${tbl} WHERE prefix_id = #{prefix :: CText}) AS @{result :: CBool}|]

-- | The policy views, every policy or the one a prefix names.
rateLimitPoliciesSQL :: SchemaName -> [TableName] -> Maybe Text -> Query RateLimitPolicyView
rateLimitPoliciesSQL schemaName tableNames mPrefix =
  let policies = arbiterRateLimitPoliciesTable schemaName
      buckets = arbiterRateLimitsTable schemaName
      throttledPerTable = unionAllOverQueueTables schemaName tableNames $ \tableName table ->
        let queue = textLiteral tableName
         in [text|
          SELECT ${queue} AS queue, rate_limit_prefix AS prefix, COUNT(*)::int8 AS throttled
          FROM ${table}
          WHERE ${throttledPredicateSQL} AND NOT suspended AND rate_limit_prefix IS NOT NULL
            AND ((SELECT prefix FROM target) IS NULL OR rate_limit_prefix = (SELECT prefix FROM target))
          GROUP BY rate_limit_prefix
        |]
      throttledJoin =
        [text|
          LEFT JOIN (
            SELECT prefix, SUM(throttled)::int8 AS throttled, jsonb_agg(queue ORDER BY throttled DESC, queue) AS queues
            FROM (${throttledPerTable}) per_table
            GROUP BY prefix
          ) throttled ON throttled.prefix = policy.prefix_id
        |]
      throttledCol, throttledJoinClause :: Text
      (throttledCol, throttledJoinClause) = case tableNames of
        [] -> ("0::int8 AS throttled_count, '[]'::jsonb AS throttled_queues", "")
        _ ->
          ( "COALESCE(throttled.throttled, 0) AS throttled_count, COALESCE(throttled.queues, '[]'::jsonb) AS throttled_queues"
          , throttledJoin
          )
   in rows
        rateLimitPolicyViewCodec
        [sql|
        WITH target AS (SELECT #{mPrefix :: Maybe CText}::text AS prefix)
        SELECT policy.prefix_id,
               policy.default_max_tokens, policy.default_refill_amount, policy.default_interval,
               policy.override_max_tokens, policy.override_refill_amount, policy.override_interval,
               COALESCE(agg.bucket_count, 0) AS bucket_count,
               ${throttledCol},
               agg.min_tokens, agg.avg_tokens
        FROM ${policies} policy
        LEFT JOIN (
          SELECT policy_prefix, COUNT(*) AS bucket_count,
                 MIN(tokens) AS min_tokens, AVG(tokens) AS avg_tokens
          FROM (
            SELECT bucket.policy_prefix, ${refilledBucketTokens} AS tokens
            FROM ${buckets} bucket JOIN ${policies} policy ON policy.prefix_id = bucket.policy_prefix
            WHERE (SELECT prefix FROM target) IS NULL OR bucket.policy_prefix = (SELECT prefix FROM target)
          ) refilled_bucket
          GROUP BY policy_prefix
        ) agg ON agg.policy_prefix = policy.prefix_id
        ${throttledJoinClause}
        WHERE (SELECT prefix FROM target) IS NULL OR policy.prefix_id = (SELECT prefix FROM target)
        ORDER BY policy.prefix_id
      |]

-- | List a prefix's buckets with effective max and lazily-refilled fill fraction,
-- paginated.
listRateLimitBucketsSQL :: SchemaName -> Text -> Int64 -> Int64 -> Query RateLimitBucketView
listRateLimitBucketsSQL schemaName prefix limit offset =
  let policies = arbiterRateLimitPoliciesTable schemaName
      buckets = arbiterRateLimitsTable schemaName
      effMax = effectivePolicyCol "policy" "max_tokens"
   in rows
        rateLimitBucketCodec
        [sql|
          SELECT rate_limit_key, policy_prefix, tokens, max_tokens,
                 tokens / NULLIF(max_tokens, 0) AS fill_fraction,
                 last_refill
          FROM (
            SELECT bucket.rate_limit_key, bucket.policy_prefix,
                   ${refilledBucketTokens} AS tokens,
                   ${effMax} AS max_tokens,
                   bucket.last_refill
            FROM ${buckets} bucket
            JOIN ${policies} policy ON policy.prefix_id = bucket.policy_prefix
            WHERE bucket.policy_prefix = #{prefix :: CText}
          ) refilled_bucket
          ORDER BY fill_fraction ASC NULLS LAST, rate_limit_key
          LIMIT #{limit :: CInt8} OFFSET #{offset :: CInt8}
        |]

-- | Set or clear a policy's override params. @Nothing@ leaves a field untouched.
-- @Just v@ writes @v@ (a null clears the override back to the default).
updateRateLimitPolicyOverridesSQL
  :: SchemaName -> Maybe (Maybe Double) -> Maybe (Maybe Double) -> Maybe (Maybe Double) -> Text -> Query ()
updateRateLimitPolicyOverridesSQL schemaName mMax mRefill mInterval prefix =
  let policies = arbiterRateLimitPoliciesTable schemaName
      setMax = isJust mMax
      maxTokens = join mMax
      setRefill = isJust mRefill
      refill = join mRefill
      setInterval = isJust mInterval
      interval = join mInterval
   in [sql|
        UPDATE ${policies}
        SET override_max_tokens = CASE WHEN #{setMax :: CBool}::boolean
                                       THEN #{maxTokens :: Maybe CFloat8}::float8
                                       ELSE override_max_tokens END,
            override_refill_amount = CASE WHEN #{setRefill :: CBool}::boolean
                                          THEN #{refill :: Maybe CFloat8}::float8
                                          ELSE override_refill_amount END,
            override_interval = CASE WHEN #{setInterval :: CBool}::boolean
                                     THEN #{interval :: Maybe CFloat8}::float8
                                     ELSE override_interval END
        WHERE prefix_id = #{prefix :: CText}
      |]
