{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# LANGUAGE TypeFamilies #-}

module Test.Arbiter.Hasql.Operations (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types
import Arbiter.Core.MonadArbiter (executeQuery, runHandlerWithConnection, withDbTransaction)
import Arbiter.Core.PoolConfig (PoolConfig (..), defaultPoolConfig)
import Arbiter.Core.QueueRegistry (QueueWithResult)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query)
import Arbiter.Test.Fixtures (TestPayload (..))
import Arbiter.Test.Operations (operationsSpec)
import Arbiter.Test.Setup (cleanupOnce, setupOnce, sharedPoolSize)
import Control.Exception (SomeException, bracket, catch, displayException, throwIO, try)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.Foldable (for_, traverse_)
import Data.Int (Int64)
import Data.Pool (withResource)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import Hasql.Connection qualified as Hasql
import Test.Hspec

import Arbiter.Hasql.Compat qualified as Compat
import Arbiter.Hasql.HasqlDb
  ( HasqlDb
  , createHasqlEnvWithPool
  , inTransaction
  , inTransactionWith
  , runHasqlDb
  , setPreparedStatements
  , withHasqlDb
  , withoutPreparedStatements
  )
import Test.Arbiter.Hasql.TestHelpers (createHasqlPool, testConnect)

testSchema :: Text
testSchema = "arbiter_hasql_ops_test"

type HasqlOpsTestRegistry = '[QueueWithResult "arbiter_hasql_ops_test" TestPayload [Text]]

testTable :: Text
testTable = "arbiter_hasql_ops_test"

type HasqlOpsDb = HasqlDb HasqlOpsTestRegistry IO

preparedCountSQL :: Query Int64
preparedCountSQL = [sql|SELECT @{n :: CInt8} FROM (SELECT count(*) AS n FROM pg_prepared_statements) counted|]

failingSQL :: Text -> Query Int64
failingSQL secret = [sql|SELECT @{n :: CInt8} FROM (SELECT (1 / 0)::bigint AS n WHERE #{secret :: CText} IS NOT NULL) failing|]

spec :: ByteString -> Spec
spec connStr = beforeAll (setupOnce connStr testSchema testTable False) $ do
  sharedPool <- runIO (createHasqlPool sharedPoolSize connStr)
  mkEnv <- runIO (createHasqlEnvWithPool (Proxy @HasqlOpsTestRegistry) sharedPool testSchema)
  around (\action -> cleanupOnce connStr testSchema testTable >> action mkEnv) $ do
    operationsSpec @TestPayload TestMessage pure runHasqlDb

    describe "Handler connection" $ do
      it "runs a handler on a borrowed pool connection when none is pinned" $ \env -> do
        result <- runHasqlDb env $ do
          _ <- HL.insertJob (defaultJob (TestMessage "Unpinned"))
          [job] <- HL.claimNextVisibleJobs 1 60 :: HasqlOpsDb [JobRead TestPayload]
          runHandlerWithConnection (\conn _ -> ["ran"] <$ liftIO (Compat.runSQL conn "SELECT 1")) job
        result `shouldBe` ["ran"]

    describe "Statement errors" $ do
      it "leaves the parameters and the SQL out of a failed statement's text" $ \env -> do
        let secret = "secret-payload" :: Text
        Left (failure :: SomeException) <- try . runHasqlDb env $ executeQuery (failingSQL secret)
        for_ [show failure, displayException failure] $ \rendered -> do
          rendered `shouldNotContain` "secret-payload"
          rendered `shouldNotContain` "SELECT"
          rendered `shouldContain` "division by zero"

    describe "Transaction Participation (inTransaction)" $ do
      it "commits job insertion within user transaction" $ \env -> do
        let job = defaultJob (TestMessage "InTx")

        withResource sharedPool $ \conn -> do
          Compat.runSQL conn "BEGIN"
          inTransaction @HasqlOpsTestRegistry conn testSchema (void (HL.insertJob job))
          Compat.runSQL conn "COMMIT"

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs 1 60) :: IO [JobRead TestPayload]
        map payload claimed `shouldBe` [TestMessage "InTx"]

      it "prepares no statement when the config disables prepared statements" $ \_ -> do
        bracket (Compat.acquireConnect (testConnect connStr) >>= either fail pure) Hasql.release $ \conn -> do
          Compat.runSQL conn "BEGIN"
          prepared <- inTransactionWith @HasqlOpsTestRegistry (setPreparedStatements False) conn testSchema $ do
            _ <- HL.claimNextVisibleJobs 1 60 :: HasqlOpsDb [JobRead TestPayload]
            executeQuery preparedCountSQL
          Compat.runSQL conn "ROLLBACK"
          prepared `shouldBe` [0]

      it "prepares no statement in withHasqlDb when the connect settings disable them" $ \_ -> do
        let connect = withoutPreparedStatements (testConnect connStr)
        prepared <- withHasqlDb (Proxy @HasqlOpsTestRegistry) connect testSchema defaultPoolConfig {poolSize = 1} $ \run ->
          run . withDbTransaction $ do
            _ <- HL.claimNextVisibleJobs 1 60 :: HasqlOpsDb [JobRead TestPayload]
            executeQuery preparedCountSQL
        prepared `shouldBe` [0]

      it "rolls back job insertion when user transaction fails" $ \env -> do
        let job = defaultJob (TestMessage "RollbackTest")

        withResource sharedPool $ \conn -> do
          Compat.runSQL conn "BEGIN"
          inTransaction @HasqlOpsTestRegistry conn testSchema (void (HL.insertJob job))
          Compat.runSQL conn "ROLLBACK"

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs 1 60) :: IO [JobRead TestPayload]
        claimed `shouldSatisfy` null

      it "commits two job inserts in one transaction" $ \env -> do
        let job1 = setGroupKey (Just "g1") $ defaultJob (TestMessage "SharedTx")
        let job2 = setGroupKey (Just "g2") $ defaultJob (TestMessage "SharedTx2")

        runHasqlDb env (withDbTransaction (traverse_ HL.insertJob [job1, job2]))

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs 2 60) :: IO [JobRead TestPayload]
        map payload claimed `shouldMatchList` [TestMessage "SharedTx", TestMessage "SharedTx2"]

      it "rolls back both job inserts when the transaction fails" $ \env -> do
        let job1 = setGroupKey (Just "g1") $ defaultJob (TestMessage "FirstJob")
        let job2 = setGroupKey (Just "g2") $ defaultJob (TestMessage "SecondJob")

        result <-
          ( runHasqlDb env $ do
              withDbTransaction $ do
                traverse_ HL.insertJob [job1, job2]
                liftIO $ throwIO (userError "Force rollback")
          )
            `catch` \(exception :: SomeException) -> pure (show exception)

        result `shouldContain` "Force rollback"

        claimed <- runHasqlDb env (HL.claimNextVisibleJobs 2 60) :: IO [JobRead TestPayload]
        claimed `shouldSatisfy` null
