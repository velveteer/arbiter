module Main (main) where

import Arbiter.Test.Config (getTestConnectionString)
import Test.Hspec

import Test.Arbiter.Simple.Operations qualified as Operations
import Test.Arbiter.Simple.PlainResult qualified as PlainResult
import Test.Arbiter.Simple.PoolSizing qualified as PoolSizing
import Test.Arbiter.Simple.Suites qualified as Suites
import Test.Arbiter.Simple.Testing qualified as Testing
import Test.Arbiter.Simple.TypeErrors qualified as TypeErrors
import Test.Arbiter.Simple.Worker qualified as Worker

main :: IO ()
main = do
  connStr <- getTestConnectionString
  hspec $ do
    describe "Arbiter.Simple.Operations" $ Operations.spec connStr
    Suites.spec connStr
    Worker.spec connStr
    describe "Arbiter.Simple.PoolSizing" $ PoolSizing.spec connStr
    describe "Arbiter.Simple.PlainResult" $ PlainResult.spec connStr
    describe "Arbiter.Simple.Testing" $ Testing.spec connStr
    describe "Arbiter.Simple.TypeErrors" $ TypeErrors.spec connStr
