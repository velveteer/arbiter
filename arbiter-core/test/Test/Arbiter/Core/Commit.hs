module Test.Arbiter.Core.Commit (spec) where

import Control.Concurrent (threadDelay)
import Control.Exception (throwIO)
import Data.IORef (newIORef, readIORef, writeIORef)
import System.Timeout (timeout)
import Test.Hspec

import Arbiter.Core.Backend (awaitCommitWithin)
import Arbiter.Core.Exceptions (CommitUnanswered (..))

spec :: Spec
spec = describe "awaitCommit" $ do
  it "delivers an interrupt only after the commit ends" $ do
    committed <- newIORef False
    timeout 20_000 (awaitCommitWithin 5 (threadDelay 200_000 >> writeIORef committed True)) `shouldReturn` Nothing
    readIORef committed `shouldReturn` True

  it "stops a commit that gets no answer within the limit" $ do
    let hung = awaitCommitWithin 0.05 (threadDelay 5_000_000)
    timeout 2_000_000 (hung `shouldThrow` \(CommitUnanswered _) -> True) `shouldReturn` Just ()

  it "rethrows the commit's own failure" $
    awaitCommitWithin 5 (throwIO (userError "refused") :: IO ()) `shouldThrow` (== userError "refused")
