module Main (main) where

import Arbiter.Test.Config (getTestConnectionString)
import Test.Hspec

import Test.Arbiter.Orville.Operations qualified as Operations
import Test.Arbiter.Orville.Suites qualified as Suites
import Test.Arbiter.Orville.Worker qualified as Worker
import Test.Arbiter.Orville.WorkerAdapters qualified as WorkerAdapters

main :: IO ()
main = do
  connStr <- getTestConnectionString
  hspec $ do
    describe "Arbiter.Orville.Operations" $ Operations.spec connStr
    Suites.spec connStr
    Worker.spec connStr
    describe "Arbiter.Orville.WorkerAdapters" $ WorkerAdapters.spec connStr
