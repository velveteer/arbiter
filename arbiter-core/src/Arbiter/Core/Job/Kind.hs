{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE DefaultSignatures #-}
{-# LANGUAGE UndecidableInstances #-}

-- | A payload's variant label, stored on the job row for filtering and grouping.
module Arbiter.Core.Job.Kind
  ( HasKind (..)
  , constructorKind
  , constructorKinds
  , GKind (..)
  ) where

import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import GHC.Generics (C1, D1, Generic (..), Generically (..), M1 (..), Meta (MetaCons), Rep, V1, (:+:) (..))
import GHC.TypeError (ErrorMessage (..), Unsatisfiable, unsatisfiable)
import GHC.TypeLits (KnownSymbol, symbolVal)

import Arbiter.Core.Defaults (Defaults)

-- | A payload's per-job variant label. Every registry payload needs an instance.
-- Derive one through 'Generically' to label a job with its constructor name, or
-- through 'Arbiter.Core.Defaults.Defaults' to leave it unlabelled:
--
-- @
-- data EmailPayload = SendEmail Text | SendDigest
--   deriving stock (Generic)
--   deriving (HasKind) via (Generically EmailPayload)
-- @
class HasKind payload where
  -- | The label stored for a job.
  kindOf :: payload -> Maybe Text
  default kindOf :: (Unsatisfiable EmptyKindInstance) => payload -> Maybe Text
  kindOf = unsatisfiable

  -- | Every label 'kindOf' can return. Empty when the set is not known.
  kindsFor :: [Text]
  default kindsFor :: (Unsatisfiable EmptyKindInstance) => [Text]
  kindsFor = unsatisfiable

-- | The error for a 'HasKind' instance with no methods.
type EmptyKindInstance = 'Text "Write kindOf and kindsFor, or derive HasKind through Generically or Defaults"

instance (GKind (Rep payload), Generic payload) => HasKind (Generically payload) where
  kindOf (Generically value) = Just (constructorKind value)
  kindsFor = constructorKinds @payload

instance HasKind (Defaults payload) where
  kindOf _ = Nothing
  kindsFor = []

-- | A value's constructor name, for a payload that wraps a sum. Requires @Generic@.
--
-- @
-- instance HasKind Envelope where
--   kindOf = Just . constructorKind . envelopePayload
--   kindsFor = constructorKinds \@EmailPayload
-- @
constructorKind :: (GKind (Rep a), Generic a) => a -> Text
constructorKind = gKindOf . from

-- | Every constructor name of a type, in declaration order.
constructorKinds :: forall a. (GKind (Rep a)) => [Text]
constructorKinds = gKindsOf @(Rep a)

-- | Constructor names of a generic representation, in declaration order.
class GKind f where
  -- | The constructor name of a value.
  gKindOf :: f a -> Text

  -- | Every constructor name.
  gKindsOf :: [Text]

instance (GKind f) => GKind (D1 d f) where
  gKindOf (M1 inner) = gKindOf inner
  gKindsOf = gKindsOf @f

instance (GKind f, GKind g) => GKind (f :+: g) where
  gKindOf (L1 inner) = gKindOf inner
  gKindOf (R1 inner) = gKindOf inner
  gKindsOf = gKindsOf @f <> gKindsOf @g

instance (KnownSymbol n) => GKind (C1 (MetaCons n fx s) f) where
  gKindOf _ = T.pack (symbolVal (Proxy @n))
  gKindsOf = [T.pack (symbolVal (Proxy @n))]

instance GKind V1 where
  gKindOf empty = case empty of {}
  gKindsOf = []
