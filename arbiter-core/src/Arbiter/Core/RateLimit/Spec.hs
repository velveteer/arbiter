{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DefaultSignatures #-}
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

    -- * Selecting a policy per job
  , HasRateLimit (..)
  , RateLimitFor
  , noLimit
  , limitBy
  , globalLimit
  , chooseWhen
  , limitByCase
  , collectPolicies

    -- * Registry reflection
  , RegistryRateLimitPolicies
  , registryRateLimitPolicies
  , registryRateLimitTables
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..))
import Data.Set (Set)
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import GHC.TypeError (ErrorMessage (..), Unsatisfiable, unsatisfiable)

import Arbiter.Core.Admission
  ( AdmissionPolicy (..)
  , CollectFor (..)
  , RegistryPolicies (..)
  , prefixedKeyParseJSON
  , prefixedKeyText
  , prefixedKeyToJSON
  , registryPolicies
  , registryPolicyTables
  , selectBy
  , selectNone
  )
import Arbiter.Core.Defaults (Defaults)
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
  -- ^ The per-key suffix, such as a tenant id.
  }
  deriving stock (Eq, Show)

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
-- per @policyInterval@. A @policyRefill@ of 0 is a manually-refilled bucket. Fields are
-- non-negative and the interval is positive. The migration rejects other values.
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

-- | A selective description of the rate-limit key for a payload. Evaluation
-- returns the job key. Static inspection returns the reachable policies.
type RateLimitFor payload = Selector RateLimitPolicy payload (Maybe RateLimitKey)

-- | This payload is unlimited.
noLimit :: RateLimitFor payload
noLimit = selectNone

-- | Limit by a fixed policy, keyed by a per-job suffix, such as a tenant id.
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

-- | A payload's per-job policy selection. Every registry payload needs an instance.
-- Derive an unlimited one through 'Arbiter.Core.Defaults.Defaults'.
class HasRateLimit payload where
  -- | The selector deciding which policy (if any) limits a given job.
  rateLimitFor :: RateLimitFor payload
  default rateLimitFor
    :: (Unsatisfiable ('Text "Write rateLimitFor or derive HasRateLimit through Defaults")) => RateLimitFor payload
  rateLimitFor = unsatisfiable

  -- | How many tokens this job spends, clamped to the bucket's range. Defaults to 1.
  rateLimitCost :: payload -> Double
  rateLimitCost _ = defaultRateLimitCost

instance HasRateLimit (Defaults payload) where
  rateLimitFor = noLimit

-- | The tokens a job spends when its payload sets no cost.
defaultRateLimitCost :: Double
defaultRateLimitCost = 1

instance (HasRateLimit payload) => CollectFor payload RateLimitPolicy where
  collectFor = collectPolicies (rateLimitFor @payload)

-- | The constraint that lets the migration collect a registry's declared policies.
type RegistryRateLimitPolicies registry = RegistryPolicies registry RateLimitPolicy

-- | Every distinct policy declared across the registry's payloads.
registryRateLimitPolicies :: forall registry. (RegistryRateLimitPolicies registry) => Set RateLimitPolicy
registryRateLimitPolicies = registryPolicies @registry @RateLimitPolicy

-- | Each registry table paired with whether its payload declares any policy.
registryRateLimitTables :: forall registry. (RegistryRateLimitPolicies registry) => [(Text, Bool)]
registryRateLimitTables = registryPolicyTables @registry @RateLimitPolicy
