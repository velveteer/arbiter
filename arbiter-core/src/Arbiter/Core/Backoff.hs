{-# LANGUAGE OverloadedStrings #-}

-- | Backoff strategies for job retry delays.
module Arbiter.Core.Backoff
  ( RetryBackoff (..)
  , BackoffStrategy (..)
  , Jitter (..)
  , ExponentialConfig (exponentialInitial, exponentialBase, exponentialCap)
  , LinearConfig (linearIncrement, linearCap)
  , exponentialBackoff
  , linearBackoff
  , constantBackoff
  , withJitter
  , defaultBackoff
  , calculateBackoff
  , applyJitter
  , retryDelay
  , maxRetryDelay
  , strategyNames
  , jitterToText
  ) where

import Data.Aeson (FromJSON (..), ToJSON (..), object, withObject, (.!=), (.:), (.:?), (.=))
import Data.Aeson.Types (Pair, Parser)
import Data.Int (Int32)
import Data.Ord (clamp)
import Data.Text (Text)
import Data.Text qualified as T
import Data.Time (NominalDiffTime)
import System.Random (randomRIO)

import Arbiter.Core.Enum (enumFromText)

-- | How long a failed job waits for its next attempt.
data RetryBackoff = RetryBackoff
  { backoffStrategy :: BackoffStrategy
  , backoffJitter :: Jitter
  }
  deriving stock (Eq, Show)

-- | First delay, multiplier and ceiling for exponential backoff.
data ExponentialConfig = ExponentialConfig
  { exponentialInitial :: NominalDiffTime
  -- ^ Delay in seconds after the first failure.
  , exponentialBase :: Double
  -- ^ Multiplier per attempt. Use @2.0@ to double.
  , exponentialCap :: NominalDiffTime
  -- ^ Maximum delay in seconds.
  }
  deriving stock (Eq, Show)

-- | Step and ceiling for linear backoff.
data LinearConfig = LinearConfig
  { linearIncrement :: NominalDiffTime
  -- ^ Seconds added per attempt.
  , linearCap :: NominalDiffTime
  -- ^ Maximum delay in seconds.
  }
  deriving stock (Eq, Show)

-- | Strategy for calculating retry delays based on attempt count.
data BackoffStrategy
  = -- | @delay = initial * base ^ (attempts - 1)@, for example 30s, 60s, 120s.
    Exponential ExponentialConfig
  | -- | @delay = increment * attempts@, for example 30s, 60s, 90s.
    Linear LinearConfig
  | -- | Same delay for all attempts.
    Constant NominalDiffTime
  deriving stock (Eq, Show)

-- | Jitter randomizes retry delays to spread out simultaneous retries.
data Jitter
  = -- | Use the exact calculated delay.
    NoJitter
  | -- | @delay = random(0, calculated_delay)@.
    FullJitter
  | -- | @delay = calculated_delay \/ 2 + random(0, calculated_delay \/ 2)@. The default.
    EqualJitter
  deriving stock (Bounded, Enum, Eq, Show)

-- | The strategy's fields and the jitter, in one flat object.
instance ToJSON RetryBackoff where
  toJSON (RetryBackoff strategy jitter) = object ("jitter" .= jitterToText jitter : strategyPairs strategy)

-- | An absent jitter means 'EqualJitter'.
instance FromJSON RetryBackoff where
  parseJSON = withObject "RetryBackoff" $ \obj -> do
    name <- obj .: "strategy" :: Parser Text
    strategy <- case name of
      "exponential" -> Exponential <$> (ExponentialConfig <$> obj .: "initial" <*> (obj .: "base" >>= number) <*> obj .: "cap")
      "linear" -> Linear <$> (LinearConfig <$> obj .: "increment" <*> obj .: "cap")
      "constant" -> Constant <$> obj .: "delay"
      _ -> fail ("Unknown backoff strategy: " <> T.unpack name)
    RetryBackoff strategy <$> obj .:? "jitter" .!= EqualJitter
    where
      -- A null reads as NaN.
      number base
        | isNaN base = fail "base must be a number"
        | otherwise = pure base

strategyPairs :: BackoffStrategy -> [Pair]
strategyPairs strategy =
  "strategy" .= strategyToText strategy : case strategy of
    Exponential (ExponentialConfig initial base cap) -> ["initial" .= initial, "base" .= base, "cap" .= cap]
    Linear (LinearConfig increment cap) -> ["increment" .= increment, "cap" .= cap]
    Constant delay -> ["delay" .= delay]

strategyToText :: BackoffStrategy -> Text
strategyToText strategy = case strategy of
  Exponential _ -> "exponential"
  Linear _ -> "linear"
  Constant _ -> "constant"

-- | Every strategy name the JSON form accepts.
strategyNames :: [Text]
strategyNames = ["exponential", "linear", "constant"]

instance ToJSON Jitter where
  toJSON = toJSON . jitterToText

instance FromJSON Jitter where
  parseJSON value = parseJSON value >>= either (fail . T.unpack) pure . enumFromText "jitter" jitterToText

-- | The JSON name of a jitter.
jitterToText :: Jitter -> Text
jitterToText jitter = case jitter of
  NoJitter -> "none"
  FullJitter -> "full"
  EqualJitter -> "equal"

-- | The delay for a 1-indexed attempt count, from zero to 'maxRetryDelay'.
calculateBackoff :: BackoffStrategy -> Int32 -> NominalDiffTime
calculateBackoff strategy attempts = clamp (0, maxRetryDelay) $ case strategy of
  Exponential (ExponentialConfig initial base cap) ->
    let delay = realToFrac initial * base ^ max 0 (attempts - 1)
     in if delay < realToFrac cap then realToFrac delay else cap
  Linear (LinearConfig increment cap) ->
    let delay = increment * fromIntegral attempts
     in min cap delay
  Constant delay ->
    delay

-- | The longest delay a backoff gives, one year.
maxRetryDelay :: NominalDiffTime
maxRetryDelay = 31_536_000

-- | Apply jitter to a calculated delay.
applyJitter :: Jitter -> NominalDiffTime -> IO NominalDiffTime
applyJitter jitter delay = case jitter of
  NoJitter -> pure delay
  FullJitter -> randomBelow delay
  EqualJitter -> (half +) <$> randomBelow half
  where
    half = delay / 2
    randomBelow limit = realToFrac <$> randomRIO (0, realToFrac limit :: Double)

-- | The wait before the next attempt, for a 1-indexed attempt count.
retryDelay :: RetryBackoff -> Int32 -> IO NominalDiffTime
retryDelay (RetryBackoff strategy jitter) = applyJitter jitter . calculateBackoff strategy

-- | @exponentialBackoff 30 2 3600@ starts at 30s and doubles each attempt, capped at 1 hour.
exponentialBackoff :: NominalDiffTime -> Double -> NominalDiffTime -> RetryBackoff
exponentialBackoff initial base cap =
  toBackoff (Exponential ExponentialConfig {exponentialInitial = initial, exponentialBase = base, exponentialCap = cap})

-- | @linearBackoff 30 300@ adds 30s per attempt, capped at 5 minutes.
linearBackoff :: NominalDiffTime -> NominalDiffTime -> RetryBackoff
linearBackoff increment cap = toBackoff (Linear LinearConfig {linearIncrement = increment, linearCap = cap})

-- | Same delay for every retry.
constantBackoff :: NominalDiffTime -> RetryBackoff
constantBackoff = toBackoff . Constant

-- | A strategy with 'EqualJitter'.
toBackoff :: BackoffStrategy -> RetryBackoff
toBackoff strategy = RetryBackoff {backoffStrategy = strategy, backoffJitter = EqualJitter}

-- | Replace the jitter.
withJitter :: Jitter -> RetryBackoff -> RetryBackoff
withJitter jitter backoff = backoff {backoffJitter = jitter}

-- | The backoff for a job that sets none.
defaultBackoff :: RetryBackoff
defaultBackoff = exponentialBackoff defaultBackoffInitial defaultBackoffBase defaultBackoffCap

-- | First delay of the default exponential backoff.
defaultBackoffInitial :: NominalDiffTime
defaultBackoffInitial = 5

-- | Base of the default exponential backoff.
defaultBackoffBase :: Double
defaultBackoffBase = 2.5

-- | Cap of the default exponential backoff.
defaultBackoffCap :: NominalDiffTime
defaultBackoffCap = 86_400
