{-# LANGUAGE RequiredTypeArguments #-}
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

import Data.Set (Set)
import Data.Set qualified as Set
import Data.Text (Text)

import Arbiter.Core.Concurrency.Spec (ConcurrencyPolicy)
import Arbiter.Core.Cron (CronDeclaration, cronDeclaration)
import Arbiter.Core.QueuePayload (QueuePayload (..))
import Arbiter.Core.QueueRegistry (RegistryTables, registryPayloads)
import Arbiter.Core.RateLimit.Spec (RateLimitPolicy)
import Arbiter.Core.Selector (collectPolicies)

-- | Every distinct rate-limit policy declared across the registry's payloads.
registryRateLimitPolicies :: forall registry -> (RegistryTables registry) => Set RateLimitPolicy
registryRateLimitPolicies registry = foldMap snd (registryPayloads registry rateLimitPolicies)

-- | Each registry table paired with whether its payload declares any rate-limit policy.
registryRateLimitTables :: forall registry -> (RegistryTables registry) => [(Text, Bool)]
registryRateLimitTables registry = fmap (not . Set.null) <$> registryPayloads registry rateLimitPolicies

-- | Every distinct concurrency policy declared across the registry's payloads.
registryConcurrencyPolicies :: forall registry -> (RegistryTables registry) => Set ConcurrencyPolicy
registryConcurrencyPolicies registry = foldMap snd (registryPayloads registry concurrencyPolicies)

-- | Each registry table paired with whether its payload declares any concurrency policy.
registryConcurrencyTables :: forall registry -> (RegistryTables registry) => [(Text, Bool)]
registryConcurrencyTables registry = fmap (not . Set.null) <$> registryPayloads registry concurrencyPolicies

-- | Each cron schedule's queue and declaration, in registry order.
registryCronSchedules :: forall registry -> (RegistryTables registry) => [(Text, CronDeclaration)]
registryCronSchedules registry = concatMap sequenceA (registryPayloads registry cronDeclarations)

rateLimitPolicies :: forall payload -> (QueuePayload payload) => Set RateLimitPolicy
rateLimitPolicies payload = collectPolicies (rateLimitFor @payload)

concurrencyPolicies :: forall payload -> (QueuePayload payload) => Set ConcurrencyPolicy
concurrencyPolicies payload = collectPolicies (concurrencyFor @payload)

cronDeclarations :: forall payload -> (QueuePayload payload) => [CronDeclaration]
cronDeclarations payload = map cronDeclaration (cronSchedules @payload)
