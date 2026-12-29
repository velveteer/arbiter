module Main (main) where

import Arbiter.Test.Config (getTestConnectionString)
import Test.Hspec

import Test.Arbiter.Hasql.Operations qualified as Operations
import Test.Arbiter.Hasql.Suites qualified as Suites
import Test.Arbiter.Hasql.Worker qualified as Worker

main :: IO ()
main = do
  connStr <- getTestConnectionString
  hspec $ do
    describe "Arbiter.Hasql.Operations" $ Operations.spec connStr
    Suites.spec connStr
    Worker.spec connStr
