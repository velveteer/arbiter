{-# LANGUAGE DuplicateRecordFields #-}

-- | Per-job concurrency limits.
--
-- This is the user-facing concurrency module. The @Arbiter.Core.Concurrency.*@ modules are internal.
--
-- Declare which policy (if any) caps each job with a 'HasConcurrency' instance. Every
-- registry payload has one. Derive an unbounded one through 'Arbiter.Core.Defaults.Defaults'.
-- The migration seeds every policy a selector can reach. The policy holds the limit.
module Arbiter.Concurrency
  ( -- * Declaring a payload's policy
    HasConcurrency (..)
  , ConcurrencyFor
  , Selector
  , noConcurrency
  , concurrencyBy
  , globalConcurrency
  , chooseWhen
  , concurrencyByCase
  , RegistryConcurrencyPolicies

    -- * Policies
  , ConcurrencyPolicy (..)
  , concurrencyPolicy
  , AdmissionPolicy (..)

    -- * Keys
  , ConcurrencyKey (..)

    -- * Management and observability views
  , ConcurrencyPolicyView (..)
  , ConcurrencyKeyView (..)
  , ConcurrencyPolicyUpdate (patchLimit)
  , unchangedConcurrencyPolicy

    -- * Operations
  , updateConcurrencyPolicyOverrides
  , setConcurrencyLimit
  , clearConcurrencyLimit
  , pruneConcurrencyKeys
  , reconcileConcurrencyCounts
  , reconcileConcurrencyCountsIfStale
  , reconcileAndPruneConcurrency
  , listConcurrencyPolicies
  , listConcurrencyKeys
  , getConcurrencyPolicy
  , concurrencyPolicyExists
  ) where

import Arbiter.Core.Admin
  ( concurrencyPolicyExists
  , getConcurrencyPolicy
  , listConcurrencyKeys
  , listConcurrencyPolicies
  , pruneConcurrencyKeys
  , reconcileAndPruneConcurrency
  , reconcileConcurrencyCounts
  , reconcileConcurrencyCountsIfStale
  , updateConcurrencyPolicyOverrides
  )
import Arbiter.Core.Admission (AdmissionPolicy (..))
import Arbiter.Core.Concurrency.Spec
  ( ConcurrencyFor
  , ConcurrencyKey (..)
  , ConcurrencyPolicy (..)
  , HasConcurrency (..)
  , RegistryConcurrencyPolicies
  , chooseWhen
  , concurrencyBy
  , concurrencyByCase
  , concurrencyPolicy
  , globalConcurrency
  , noConcurrency
  )
import Arbiter.Core.Concurrency.Stats
  ( ConcurrencyKeyView (..)
  , ConcurrencyPolicyUpdate (..)
  , ConcurrencyPolicyView (..)
  , unchangedConcurrencyPolicy
  )
import Arbiter.Core.HighLevel (clearConcurrencyLimit, setConcurrencyLimit)
import Arbiter.Core.Selector (Selector)
