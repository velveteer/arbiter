{-# LANGUAGE OverloadedStrings #-}

module Test.Arbiter.Core.Commit (spec) where

import Control.Concurrent (threadDelay)
import Control.Exception (throwIO)
import Control.Monad (when)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.ByteString qualified as BS
import Data.IORef (newIORef, readIORef, writeIORef)
import GHC.Clock (getMonotonicTime)
import System.Timeout (timeout)
import Test.Hspec

import Arbiter.Core.Backend
  ( Db
  , Driver (..)
  , TransactionState (..)
  , awaitCommitWithin
  , inTransaction
  , withSavepointTransaction
  )
import Arbiter.Core.Exceptions (CommitUnanswered (..))
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..))

spec :: Spec
spec = awaitCommitSpec >> savepointSpec

savepointSpec :: Spec
savepointSpec = describe "withSavepointTransaction" $ do
  it "lets an interrupt end a savepoint rollback that gets no answer" $ do
    started <- getMonotonicTime
    timeout 100_000 (nested (threadDelay 2_000_000)) `shouldReturn` Nothing
    ended <- getMonotonicTime
    ended - started `shouldSatisfy` (< 1)

  it "keeps the action's exception when the savepoint rollback fails" $
    nested (throwIO (userError "rollback")) `shouldThrow` (== userError "action")

-- | A nested transaction whose action throws, over a connection that runs only the rollback.
nested :: IO () -> IO ()
nested rollback = inTransaction driver () (withSavepointTransaction runSql (\_ -> pure TransactionOpen) (\_ -> id) failing)
  where
    runSql :: () -> ByteString -> IO ()
    runSql _ sql = when ("ROLLBACK" `BS.isPrefixOf` sql) rollback
    failing :: Db () () (Registry "commit_test" '[]) IO ()
    failing = liftIO (throwIO (userError "action"))
    driver = Driver {withListenConn = \_ _ -> pure (), isIdle = \_ -> pure True, initialConfig = ()}

awaitCommitSpec :: Spec
awaitCommitSpec = describe "awaitCommit" $ do
  it "delivers an interrupt only after the commit ends" $ do
    committed <- newIORef False
    timeout 20_000 (awaitCommitWithin 5 (threadDelay 200_000 >> writeIORef committed True)) `shouldReturn` Nothing
    readIORef committed `shouldReturn` True

  it "stops a commit that gets no answer within the limit" $ do
    let hung = awaitCommitWithin 0.05 (threadDelay 5_000_000)
    timeout 2_000_000 (hung `shouldThrow` \(CommitUnanswered _) -> True) `shouldReturn` Just ()

  it "rethrows the commit's own failure" $
    awaitCommitWithin 5 (throwIO (userError "refused") :: IO ()) `shouldThrow` (== userError "refused")
