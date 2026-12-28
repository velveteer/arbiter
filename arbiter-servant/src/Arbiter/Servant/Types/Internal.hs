{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- The lease request types with their constructors.
module Arbiter.Servant.Types.Internal
  ( ClaimRequest (..)
  , defaultClaimRequest
  , JobLease (..)
  , AckRequest (..)
  , toAckRequest
  , ReleaseRequest (..)
  , toReleaseRequest
  , ExtendRequest (..)
  , toExtendRequest
  , FailRequest (..)
  , toFailRequest
  , finite
  , storable
  ) where

import Arbiter.Core.Codec (storableTime)
import Data.Aeson
  ( FromJSON (..)
  , ToJSON (..)
  , Value (Object)
  , object
  , withObject
  , (.!=)
  , (.:)
  , (.:?)
  , (.=)
  )
import Data.Aeson.Types (Pair, Parser)
import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (UTCTime)
import Data.UUID.Types (UUID)
import GHC.Generics (Generic, Generically (..))

-- | A consumer's request to lease visible jobs.
data ClaimRequest = ClaimRequest
  { maxJobs :: Maybe Int
  -- ^ Jobs to claim. See 'Arbiter.Servant.Types.defaultClaimJobs' and 'Arbiter.Servant.Types.claimJobsRange'.
  , leaseSeconds :: Maybe Double
  -- ^ Lease length in seconds. See 'Arbiter.Servant.Types.defaultLeaseSeconds' and 'Arbiter.Servant.Types.leaseSecondsRange'.
  }
  deriving stock (Eq, Generic, Show)
  deriving (FromJSON, ToJSON) via Generically ClaimRequest

-- | A claim that leaves every field to the server's default.
defaultClaimRequest :: ClaimRequest
defaultClaimRequest = ClaimRequest {maxJobs = Nothing, leaseSeconds = Nothing}

-- | Proof that the caller still holds a claimed job.
data JobLease = JobLease
  { jlClaimSeq :: Int64
  , jlClaimedBy :: UUID
  }
  deriving stock (Eq, Show)

instance FromJSON JobLease where
  parseJSON = withObject "JobLease" $ \obj ->
    JobLease <$> obj .: "claimSeq" <*> obj .: "claimedBy"

-- | Shared JSON fields for a lease. Request encoders append request-specific fields.
jobLeasePairs :: JobLease -> [Pair]
jobLeasePairs lease = ["claimSeq" .= jlClaimSeq lease, "claimedBy" .= jlClaimedBy lease]

instance ToJSON JobLease where
  toJSON = object . jobLeasePairs

-- | A lease and an optional stored result. An absent result performs a plain ack.
data AckRequest result = AckRequest
  { arLease :: JobLease
  -- ^ The lease. Its fields are flattened into the object.
  , arResult :: Maybe result
  }
  deriving stock (Eq, Show)

-- | Ack with no stored result.
toAckRequest :: JobLease -> AckRequest result
toAckRequest lease = AckRequest {arLease = lease, arResult = Nothing}

instance (FromJSON result) => FromJSON (AckRequest result) where
  parseJSON = withObject "AckRequest" $ \obj ->
    AckRequest <$> parseJSON (Object obj) <*> obj .:? "result"

instance (ToJSON result) => ToJSON (AckRequest result) where
  toJSON req = object (jobLeasePairs (arLease req) <> foldMap (\stored -> ["result" .= stored]) (arResult req))

-- | A lease and an optional delay before the job is claimable again.
data ReleaseRequest = ReleaseRequest
  { rrLease :: JobLease
  -- ^ The lease. Its fields are flattened into the object.
  , rrRetryAfter :: Maybe Double
  -- ^ Delay in seconds, in place of the lease's end. Clamped to 'Arbiter.Servant.Types.retryAfterSecondsRange'.
  }
  deriving stock (Eq, Show)

-- | Give the job back. It is claimable when its lease ends.
toReleaseRequest :: JobLease -> ReleaseRequest
toReleaseRequest lease = ReleaseRequest {rrLease = lease, rrRetryAfter = Nothing}

instance FromJSON ReleaseRequest where
  parseJSON = withObject "ReleaseRequest" $ \obj ->
    ReleaseRequest <$> parseJSON (Object obj) <*> obj .:? "retryAfterSeconds"

instance ToJSON ReleaseRequest where
  toJSON req =
    object (jobLeasePairs (rrLease req) <> foldMap (\delay -> ["retryAfterSeconds" .= delay]) (rrRetryAfter req))

-- | A number that is not infinite or NaN. Aeson reads @null@ as NaN for a required 'Double'.
finite :: String -> Double -> Parser Double
finite name value
  | isNaN value || isInfinite value = fail (name <> " must be a finite number")
  | otherwise = pure value

-- | A time that PostgreSQL can hold.
storable :: String -> UTCTime -> Parser UTCTime
storable name at
  | storableTime at = pure at
  | otherwise = fail (name <> " must be from year 1 to year 294276")

-- | A lease plus the window to hide the job for, counted from now.
data ExtendRequest = ExtendRequest
  { erLease :: JobLease
  -- ^ The lease. Its fields are flattened into the object.
  , erSeconds :: Double
  -- ^ Clamped to 'Arbiter.Servant.Types.leaseSecondsRange'.
  }
  deriving stock (Eq, Show)

-- | Hide the job for this many seconds from now.
toExtendRequest :: JobLease -> Double -> ExtendRequest
toExtendRequest lease seconds = ExtendRequest {erLease = lease, erSeconds = seconds}

instance FromJSON ExtendRequest where
  parseJSON = withObject "ExtendRequest" $ \obj ->
    ExtendRequest <$> parseJSON (Object obj) <*> (obj .: "leaseSeconds" >>= finite "leaseSeconds")

instance ToJSON ExtendRequest where
  toJSON req = object (jobLeasePairs (erLease req) <> ["leaseSeconds" .= erSeconds req])

-- | A lease and the failure to record for its job.
data FailRequest = FailRequest
  { frLease :: JobLease
  -- ^ The lease. Its fields are flattened into the object.
  , frError :: Text
  , frRetryAfter :: Maybe Double
  -- ^ Retry delay in seconds, in place of the backoff. Clamped to 'Arbiter.Servant.Types.retryAfterSecondsRange'.
  , frRetryable :: Bool
  -- ^ 'False' sends the job straight to the DLQ. A request that omits it means 'True'.
  }
  deriving stock (Eq, Show)

-- | Record this error. The job retries after its backoff.
toFailRequest :: JobLease -> Text -> FailRequest
toFailRequest lease message =
  FailRequest {frLease = lease, frError = message, frRetryAfter = Nothing, frRetryable = True}

instance FromJSON FailRequest where
  parseJSON = withObject "FailRequest" $ \obj ->
    FailRequest
      <$> parseJSON (Object obj)
      <*> obj .: "error"
      <*> obj .:? "retryAfterSeconds"
      <*> obj .:? "retryable" .!= True

instance ToJSON FailRequest where
  toJSON req =
    object $
      jobLeasePairs (frLease req)
        <> ["error" .= frError req, "retryable" .= frRetryable req]
        <> foldMap (\delay -> ["retryAfterSeconds" .= delay]) (frRetryAfter req)
