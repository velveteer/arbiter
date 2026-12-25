{-# LANGUAGE DuplicateRecordFields #-}

-- | Per-job rate limiting.
--
-- This is the user-facing rate-limit module. The @Arbiter.Core.RateLimit.*@ modules are internal.
--
-- Declare which policy (if any) limits each job with 'rateLimitFor' in the payload's
-- 'QueuePayload' instance.
-- The migration seeds every policy a selector can reach.
module Arbiter.RateLimit
  ( -- * Declaring a payload's policy
    QueuePayload (..)
  , RateLimitFor
  , Selector
  , noLimit
  , limitBy
  , globalLimit
  , chooseWhen
  , limitByCase

    -- * Policies
  , RateLimitPolicy (..)
  , tokenBucket
  , AdmissionPolicy (..)

    -- * Bucket durability
  , Durability (..)

    -- * Keys
  , RateLimitKey (..)

    -- * Management and observability views
  , RateLimitPolicyView (..)
  , RateLimitBucketView (..)
  , RateLimitPolicyUpdate (patchMaxTokens, patchRefillAmount, patchIntervalSeconds)
  , unchangedRateLimitPolicy

    -- * Operations
  , addRateLimitTokens
  , pruneRateLimitBuckets
  , resetRateLimitBuckets
  , listRateLimitPolicies
  , listRateLimitBuckets
  , updateRateLimitPolicyOverrides
  , setRateLimit
  , clearRateLimit
  , getRateLimitPolicy
  , rateLimitPolicyExists
  ) where

import Arbiter.Core.Admin
  ( getRateLimitPolicy
  , listRateLimitBuckets
  , listRateLimitPolicies
  , pruneRateLimitBuckets
  , rateLimitPolicyExists
  , updateRateLimitPolicyOverrides
  )
import Arbiter.Core.Admission (AdmissionPolicy (..))
import Arbiter.Core.HighLevel (addRateLimitTokens, clearRateLimit, resetRateLimitBuckets, setRateLimit)
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.RateLimit.Spec
  ( Durability (..)
  , RateLimitFor
  , RateLimitKey (..)
  , RateLimitPolicy (..)
  , chooseWhen
  , globalLimit
  , limitBy
  , limitByCase
  , noLimit
  , tokenBucket
  )
import Arbiter.Core.RateLimit.Stats
  ( RateLimitBucketView (..)
  , RateLimitPolicyUpdate (..)
  , RateLimitPolicyView (..)
  , unchangedRateLimitPolicy
  )
import Arbiter.Core.Selector (Selector)
