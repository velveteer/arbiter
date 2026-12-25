{-# LANGUAGE AllowAmbiguousTypes #-}

-- | A payload's variant label, stored on the job row for filtering and grouping.
module Arbiter.Core.Job.Kind
  ( Kinds (..)
  , noKinds
  , constructorKinds
  , GKind (..)
  ) where

import Data.Functor.Contravariant (Contravariant (..))
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Data.Text qualified as T
import GHC.Generics (C1, D1, Generic (..), M1 (..), Meta (MetaCons), Rep, V1, (:+:) (..))
import GHC.TypeLits (KnownSymbol, symbolVal)

-- | How a payload type labels its jobs. Use 'contramap' to label a wrapper by the
-- payload inside it:
--
-- @
-- instance QueuePayload Envelope where
--   jobKinds = contramap envelopePayload constructorKinds
-- @
data Kinds payload = Kinds
  { kindLabels :: [Text]
  -- ^ Every label 'kindLabel' can return. Empty when the set is not known.
  , kindLabel :: payload -> Maybe Text
  -- ^ The label stored for a job.
  }

instance Contravariant Kinds where
  contramap unwrap inner = Kinds {kindLabels = kindLabels inner, kindLabel = kindLabel inner . unwrap}

-- | Jobs are unlabelled.
noKinds :: Kinds payload
noKinds = Kinds {kindLabels = [], kindLabel = const Nothing}

-- | Label each job with its constructor name. The labels are in declaration order.
constructorKinds :: forall payload. (GKind (Rep payload), Generic payload) => Kinds payload
constructorKinds = Kinds {kindLabels = gKindsOf @(Rep payload), kindLabel = Just . gKindOf . from}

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
