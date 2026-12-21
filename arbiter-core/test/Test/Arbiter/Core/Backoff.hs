{-# LANGUAGE OverloadedStrings #-}

module Test.Arbiter.Core.Backoff (spec) where

import Data.Aeson (decode, encode)
import Test.Hspec (Spec, describe, it, shouldBe)

import Arbiter.Core.Backoff
  ( Jitter (..)
  , RetryBackoff (..)
  , calculateBackoff
  , constantBackoff
  , defaultBackoff
  , exponentialBackoff
  , linearBackoff
  , maxRetryDelay
  , withJitter
  )
import Arbiter.Core.Job.Types (defaultMaxAttempts)

spec :: Spec
spec = describe "backoff" $ do
  it "starts an exponential delay at its initial value" $
    map (`delayAt` exponentialBackoff 30 2 200) [1, 2, 3, 4] `shouldBe` [30, 60, 120, 200]
  it "retries a default job for hours before its attempts run out" $
    sum (map (`delayAt` defaultBackoff) [1 .. defaultMaxAttempts - 1]) `shouldBe` 12_712.32421875
  it "waits a day at most between retries of a default job" $
    map (`delayAt` defaultBackoff) [1, 2, 20] `shouldBe` [5, 12.5, 86_400]
  it "caps large attempt counts before converting to a time interval" $
    delayAt 10_000 (exponentialBackoff 1 2 300) `shouldBe` 300
  it "returns a fractional cap exactly" $
    delayAt 5 (exponentialBackoff 1 2 0.3) `shouldBe` 0.3
  it "keeps a delay between zero and the longest delay" $
    map (delayAt 2) [constantBackoff (-5), exponentialBackoff 1 (-2) 300, constantBackoff (maxRetryDelay * 2)]
      `shouldBe` [0, 0, maxRetryDelay]
  it "gives the cap when the delay is not a number" $
    delayAt 2 (exponentialBackoff 1 (0 / 0) 300) `shouldBe` 300
  it "round-trips every strategy and jitter through JSON" $ do
    let backoffs =
          [ withJitter jitter backoff
          | jitter <- [minBound .. maxBound]
          , backoff <- [defaultBackoff, exponentialBackoff 1 1.5 0.3, linearBackoff 30 600, constantBackoff 0.1]
          ]
    traverse (decode . encode) backoffs `shouldBe` Just backoffs
  it "reads an absent jitter as equal" $
    decode "{\"strategy\":\"constant\",\"delay\":60}" `shouldBe` Just (withJitter EqualJitter (constantBackoff 60))
  it "refuses a strategy it does not know" $
    (decode "{\"strategy\":\"other\",\"delay\":60}" :: Maybe RetryBackoff) `shouldBe` Nothing
  it "reads back a negative time or base as it was set" $ do
    let backoffs =
          [ constantBackoff (-1)
          , linearBackoff (-1) 60
          , linearBackoff 1 (-1)
          , exponentialBackoff 1 0 60
          , exponentialBackoff 1 (-2) 60
          ]
    traverse (decode . encode) backoffs `shouldBe` Just backoffs
  it "refuses a base that is not a number" $
    (decode "{\"strategy\":\"exponential\",\"initial\":1,\"base\":null,\"cap\":60}" :: Maybe RetryBackoff)
      `shouldBe` Nothing
  where
    delayAt attempts backoff = calculateBackoff (backoffStrategy backoff) attempts
