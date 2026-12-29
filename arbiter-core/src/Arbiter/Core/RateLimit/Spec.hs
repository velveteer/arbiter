{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Per-job token-bucket rate limits. A payload's 'rateLimitFor' describes how
-- to select its policy and key. Static inspection finds all policies that the
-- migration must initialize.
module Arbiter.Core.RateLimit.Spec
  ( -- * Core types
    Durability (..)
  , RateLimitKey (..)
  , toRateLimitKey
  , rateLimitKeyText
  , RateLimitPolicy (..)
  , tokenBucket
  , policyRangeError

    -- * Selecting a policy per job
  , RateLimitFor
  , noLimit
  , limitBy
  , globalLimit
  , chooseWhen
  , limitByCase
  , collectPolicies
  , defaultRateLimitCost
  ) where

import Control.Applicative (asum)
import Data.Aeson (FromJSON (..), ToJSON (..))
import Data.Text (Text)
import Data.Time (NominalDiffTime)

import Arbiter.Core.Admission
  ( AdmissionPolicy (..)
  , prefixedKeyParseJSON
  , prefixedKeyText
  , prefixedKeyToJSON
  , selectBy
  , selectNone
  )
import Arbiter.Core.Enum (showText)
import Arbiter.Core.Selector (Selector, chooseWhen, collectPolicies, selectByCase)

-- | Whether the rate-limit bucket table is WAL-logged. Set by the migration config.
data Durability
  = -- | WAL-logged. Buckets survive a crash.
    Durable
  | -- | Not WAL-logged. A crash resets the buckets. The migrations use this by default.
    Unlogged
  deriving stock (Eq, Show)

-- | A resolved key with a prefix and per-key suffix. The stored form is
-- @prefix:suffix@.
data RateLimitKey = RateLimitKey
  { rlkPrefix :: Text
  -- ^ The policy prefix.
  , rlkSuffix :: Text
  -- ^ The per-key suffix, such as a recipient domain.
  }
  deriving stock (Eq, Ord, Show)

-- | A rate-limit key from its prefix and suffix.
toRateLimitKey :: Text -> Text -> RateLimitKey
toRateLimitKey prefix suffix = RateLimitKey {rlkPrefix = prefix, rlkSuffix = suffix}

instance ToJSON RateLimitKey where
  toJSON (RateLimitKey prefix suffix) = prefixedKeyToJSON prefix suffix

instance FromJSON RateLimitKey where
  parseJSON = prefixedKeyParseJSON "RateLimitKey" toRateLimitKey

-- | The stored key text, @prefix:suffix@.
rateLimitKeyText :: RateLimitKey -> Text
rateLimitKeyText (RateLimitKey prefix suffix) = prefixedKeyText prefix suffix

-- | A token-bucket policy. Burst @policyMax@, refilling continuously at @policyRefill@
-- per @policyInterval@. A @policyRefill@ of 0 is a manually-refilled bucket. The migration
-- rejects values that 'policyRangeError' reports.
data RateLimitPolicy = RateLimitPolicy
  { policyPrefix :: Text
  -- ^ The key prefix. It must not contain @:@.
  , policyMax :: Double
  -- ^ The bucket capacity, in tokens.
  , policyRefill :: Double
  -- ^ The tokens added per interval.
  , policyInterval :: NominalDiffTime
  -- ^ The refill interval.
  }
  deriving stock (Eq, Ord, Show)

instance AdmissionPolicy RateLimitPolicy where
  policyPrefixOf = policyPrefix

-- | @count@ per @period@, with a burst of @count@. The period is floored to a
-- tiny positive value. The prefix must not contain @:@, the key separator. The
-- migration enforces this.
tokenBucket :: Text -> Double -> NominalDiffTime -> RateLimitPolicy
tokenBucket prefix count period =
  RateLimitPolicy
    { policyPrefix = prefix
    , policyMax = count
    , policyRefill = count
    , policyInterval = max minRefillInterval period
    }

-- | The shortest refill interval a token bucket takes.
minRefillInterval :: NominalDiffTime
minRefillInterval = 1e-6

-- | The smallest capacity or refill amount other than 0.
minPolicyAmount :: Double
minPolicyAmount = 1e-9

-- | The largest capacity, refill amount or interval in seconds.
maxPolicyValue :: Double
maxPolicyValue = 1e15

-- | The first value out of range among a capacity, a refill amount and an interval in
-- seconds. The bucket arithmetic does not overflow or underflow on values in range.
policyRangeError :: Maybe Double -> Maybe Double -> Maybe Double -> Maybe Text
policyRangeError size refill interval =
  asum
    [ size >>= amountError "max tokens"
    , refill >>= amountError "refill amount"
    , interval >>= intervalError
    ]
  where
    amountError label amount
      | amount == 0 || inRange minPolicyAmount amount = Nothing
      | otherwise = Just (label <> " must be 0 or " <> bounds minPolicyAmount)
    intervalError seconds
      | inRange shortest seconds = Nothing
      | otherwise = Just ("interval must be " <> bounds shortest <> " seconds")
    shortest = realToFrac minRefillInterval
    inRange low value = value >= low && value <= maxPolicyValue
    bounds low = "from " <> showText low <> " to " <> showText maxPolicyValue

-- | A selective description of the rate-limit key for a payload. Evaluation
-- returns the job key. Static inspection returns the reachable policies.
type RateLimitFor payload = Selector RateLimitPolicy payload (Maybe RateLimitKey)

-- | This payload is unlimited.
noLimit :: RateLimitFor payload
noLimit = selectNone

-- | Limit by a fixed policy, keyed by a per-job suffix, such as a recipient domain.
limitBy :: RateLimitPolicy -> (payload -> Text) -> RateLimitFor payload
limitBy = selectBy toRateLimitKey

-- | Limit by a fixed policy under one shared key (a single global bucket).
globalLimit :: RateLimitPolicy -> Text -> RateLimitFor payload
globalLimit pol suffix = limitBy pol (const suffix)

-- | N-way 'chooseWhen'. Maps the job to a finite tag, then each tag to its selector.
-- Policy collection evaluates every tag in @[minBound..maxBound]@. The tag's
-- 'Bounded'\/'Enum' and the selector must be total over @k@.
limitByCase :: (Bounded k, Enum k, Eq k) => (payload -> k) -> (k -> RateLimitFor payload) -> RateLimitFor payload
limitByCase = selectByCase

-- | The tokens a job spends when its payload sets no cost.
defaultRateLimitCost :: Double
defaultRateLimitCost = 1
