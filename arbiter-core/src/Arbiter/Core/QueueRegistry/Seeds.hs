{-# LANGUAGE AllowAmbiguousTypes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- The policies and cron schedules a registry's payloads declare. Migrations write them.
module Arbiter.Core.QueueRegistry.Seeds
  ( registryRateLimitPolicies
  , registryRateLimitTables
  , registryConcurrencyPolicies
  , registryConcurrencyTables
  , registryCronSchedules
  ) where

import Data.Proxy (Proxy (..))
import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)

import Arbiter.Core.Concurrency.Spec (ConcurrencyPolicy)
import Arbiter.Core.Cron (CronDeclaration, cronDeclaration)
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.QueueRegistry (RegistryTables (..))
import Arbiter.Core.RateLimit.Spec (RateLimitPolicy)
import Arbiter.Core.Selector (collectPolicies)

-- | Every distinct rate-limit policy declared across the registry's payloads.
registryRateLimitPolicies :: forall registry. (RegistryTables registry) => Set RateLimitPolicy
registryRateLimitPolicies = foldMap snd (registryPayloads (Proxy @registry) rateLimitPolicies)

-- | Each registry table paired with whether its payload declares any rate-limit policy.
registryRateLimitTables :: forall registry. (RegistryTables registry) => [(Text, Bool)]
registryRateLimitTables = fmap (not . Set.null) <$> registryPayloads (Proxy @registry) rateLimitPolicies

-- | Every distinct concurrency policy declared across the registry's payloads.
registryConcurrencyPolicies :: forall registry. (RegistryTables registry) => Set ConcurrencyPolicy
registryConcurrencyPolicies = foldMap snd (registryPayloads (Proxy @registry) concurrencyPolicies)

-- | Each registry table paired with whether its payload declares any concurrency policy.
registryConcurrencyTables :: forall registry. (RegistryTables registry) => [(Text, Bool)]
registryConcurrencyTables = fmap (not . Set.null) <$> registryPayloads (Proxy @registry) concurrencyPolicies

-- | Each cron schedule's queue and declaration, in registry order.
registryCronSchedules :: forall registry. (RegistryTables registry) => [(Text, CronDeclaration)]
registryCronSchedules = concatMap sequenceA (registryPayloads (Proxy @registry) cronDeclarations)

rateLimitPolicies :: forall payload. (QueuePayload payload) => Proxy payload -> Set RateLimitPolicy
rateLimitPolicies _ = collectPolicies (rateLimitFor @payload)

concurrencyPolicies :: forall payload. (QueuePayload payload) => Proxy payload -> Set ConcurrencyPolicy
concurrencyPolicies _ = collectPolicies (concurrencyFor @payload)

cronDeclarations :: forall payload. (QueuePayload payload) => Proxy payload -> [CronDeclaration]
cronDeclarations _ = map cronDeclaration (cronSchedules @payload)
