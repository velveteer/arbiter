{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Per-job concurrency limits. A payload's 'concurrencyFor' describes how to
-- select a policy and key. Static inspection finds all policies that the migration
-- must initialize. Each selected policy supplies the limit.
module Arbiter.Core.Concurrency.Spec
  ( -- * Core types
    ConcurrencyKey (..)
  , toConcurrencyKey
  , concurrencyKeyText
  , ConcurrencyPolicy (..)
  , concurrencyPolicy

    -- * Selecting a policy per job
  , ConcurrencyFor
  , noConcurrency
  , concurrencyBy
  , globalConcurrency
  , chooseWhen
  , concurrencyByCase
  , collectPolicies
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..))
import Data.Int (Int32)
import Data.Text (Text)

import Arbiter.Core.Admission
  ( AdmissionPolicy (..)
  , prefixedKeyParseJSON
  , prefixedKeyText
  , prefixedKeyToJSON
  , selectBy
  , selectNone
  )
import Arbiter.Core.Selector (Selector, chooseWhen, collectPolicies, selectByCase)

-- | A resolved concurrency key with a policy prefix and per-key suffix. The
-- stored form is @prefix:suffix@.
data ConcurrencyKey = ConcurrencyKey
  { ckPrefix :: Text
  -- ^ The policy prefix.
  , ckSuffix :: Text
  -- ^ The per-key suffix, such as a recipient domain.
  }
  deriving stock (Eq, Ord, Show)

-- | A concurrency key from its prefix and suffix.
toConcurrencyKey :: Text -> Text -> ConcurrencyKey
toConcurrencyKey prefix suffix = ConcurrencyKey {ckPrefix = prefix, ckSuffix = suffix}

instance ToJSON ConcurrencyKey where
  toJSON (ConcurrencyKey prefix suffix) = prefixedKeyToJSON prefix suffix

instance FromJSON ConcurrencyKey where
  parseJSON = prefixedKeyParseJSON "ConcurrencyKey" toConcurrencyKey

-- | The stored key text, @prefix:suffix@.
concurrencyKeyText :: ConcurrencyKey -> Text
concurrencyKeyText (ConcurrencyKey prefix suffix) = prefixedKeyText prefix suffix

-- | A concurrency policy. At most @cpLimit@ jobs are in flight per key under @cpPrefix@. The
-- default is seeded. An operator override on the policy takes precedence.
data ConcurrencyPolicy = ConcurrencyPolicy
  { cpPrefix :: Text
  -- ^ The key prefix. It must not contain @:@.
  , cpLimit :: Int32
  -- ^ The default in-flight limit per key, in jobs. The migration rejects a
  -- declared limit below 1.
  }
  deriving stock (Eq, Ord, Show)

instance AdmissionPolicy ConcurrencyPolicy where
  policyPrefixOf = cpPrefix

-- | A policy named @prefix@ admitting at most @limit@ concurrent jobs per key. The cap is
-- floored at 1. Pause it with @'Arbiter.Concurrency.setConcurrencyLimit' policy {cpLimit = 0}@.
-- The prefix must not contain @:@, the key separator. The migration enforces this.
concurrencyPolicy :: Text -> Int32 -> ConcurrencyPolicy
concurrencyPolicy prefix limit = ConcurrencyPolicy {cpPrefix = prefix, cpLimit = max minConcurrencyLimit limit}

-- | The lowest per-key limit a policy takes.
minConcurrencyLimit :: Int32
minConcurrencyLimit = 1

-- | A selective description of the concurrency key for a payload. Evaluation
-- returns the job key. Static inspection returns the reachable policies.
type ConcurrencyFor payload = Selector ConcurrencyPolicy payload (Maybe ConcurrencyKey)

-- | This payload is unbounded.
noConcurrency :: ConcurrencyFor payload
noConcurrency = selectNone

-- | Cap by a fixed policy, keyed by a per-job suffix, such as a recipient domain.
concurrencyBy :: ConcurrencyPolicy -> (payload -> Text) -> ConcurrencyFor payload
concurrencyBy = selectBy toConcurrencyKey

-- | Cap by a fixed policy under one shared key.
globalConcurrency :: ConcurrencyPolicy -> Text -> ConcurrencyFor payload
globalConcurrency pol suffix = concurrencyBy pol (const suffix)

-- | N-way 'chooseWhen'. Maps the job to a finite tag, then each tag to its selector.
-- Policy collection evaluates every tag in @[minBound..maxBound]@. The tag's
-- 'Bounded'\/'Enum' and the selector must be total over @k@.
concurrencyByCase
  :: (Bounded k, Enum k, Eq k) => (payload -> k) -> (k -> ConcurrencyFor payload) -> ConcurrencyFor payload
concurrencyByCase = selectByCase
