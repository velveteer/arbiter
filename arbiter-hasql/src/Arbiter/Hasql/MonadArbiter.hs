{-# LANGUAGE OverloadedStrings #-}

-- | hasql primitives for writing a custom 'Arbiter.Core.MonadArbiter.MonadArbiter' instance.
--
-- A handler runs its own typed queries on the current transaction's connection with
-- 'Arbiter.Hasql.HasqlDb.withConn':
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Hasql qualified as ArbH
--
-- instance Arb.MonadArbiter MyApp where
--   type RegistryOf MyApp = MyRegistry
--   executeQuery             = ArbH.hasqlExecuteQuery
--   executeQueryPrepared     = ArbH.hasqlExecuteQueryPrepared True
--   executeStatement         = ArbH.hasqlExecuteStatement
--   withDbTransaction        = ArbH.hasqlWithDbTransaction
--   withHeldConnection       = ArbH.hasqlWithHeldConnection
--   getListener              = asks appListener
-- @
--
-- The primitives also need a @HasPoolState Hasql.Connection MyApp@ instance. See
-- 'Arbiter.Hasql.HasqlDb.HasPoolState'.
module Arbiter.Hasql.MonadArbiter
  ( -- * MonadArbiter implementation
    hasqlExecuteQuery
  , hasqlExecuteQueryPrepared
  , hasqlExecuteStatement
  , hasqlWithDbTransaction
  , hasqlWithHeldConnection
  ) where

import Arbiter.Core.Backend (HasPoolState, awaitCommit, pinConnection, withConn, withSavepointTransaction)
import Arbiter.Core.MonadArbiter (Query (..), refuseNul)
import Control.Exception (onException)
import Control.Monad (void, when)
import Control.Monad.IO.Class (liftIO)
import Data.Int (Int64)
import Hasql.Connection qualified as Hasql
import Hasql.Decoders qualified as D
import Hasql.Session qualified as Session
import Hasql.Statement qualified as S
import UnliftIO (MonadUnliftIO, mask, tryAny)

import Arbiter.Hasql.Compat (commitSQL, connectionInTransaction, connectionTransactionState, runSQL)
import Arbiter.Hasql.Decode qualified as Decode
import Arbiter.Hasql.Encode qualified as Encode
import Arbiter.Hasql.Error (orThrowHasql)

-- | Run a query unprepared, decoding rows.
hasqlExecuteQuery
  :: (HasPoolState Hasql.Connection m, MonadUnliftIO m)
  => Query a
  -> m [a]
hasqlExecuteQuery = hasqlExecuteQueryPrepared False

-- | 'hasqlExecuteQuery', prepared once per connection when the flag is on.
hasqlExecuteQueryPrepared
  :: (HasPoolState Hasql.Connection m, MonadUnliftIO m)
  => Bool
  -> Query a
  -> m [a]
hasqlExecuteQueryPrepared prepare query = do
  refuseNul (qParams query)
  withConn $ \conn ->
    liftIO . runStatement conn $
      mkStatement (qPositional query) (Encode.buildEncoder (qParams query)) (Decode.hasqlRowDecoder (qDecode query))
  where
    mkStatement = if prepare then S.preparable else S.unpreparable

-- | Run a statement unprepared, returning rows affected.
hasqlExecuteStatement
  :: (HasPoolState Hasql.Connection m, MonadUnliftIO m)
  => Query a
  -> m Int64
hasqlExecuteStatement query = do
  refuseNul (qParams query)
  withConn $ \conn ->
    liftIO . runStatement conn $
      S.unpreparable (qPositional query) (Encode.buildEncoder (qParams query)) D.rowsAffected

runStatement :: Hasql.Connection -> S.Statement () r -> IO r
runStatement conn stmt = Hasql.use conn (Session.statement () stmt) >>= orThrowHasql

-- | Transaction bracket at @READ COMMITTED@, whatever the session's default. Nests via
-- savepoints.
hasqlWithDbTransaction :: (HasPoolState Hasql.Connection m, MonadUnliftIO m) => m a -> m a
hasqlWithDbTransaction = withSavepointTransaction runSQL connectionTransactionState beginCommitOrRollback

beginCommitOrRollback :: Hasql.Connection -> IO a -> IO a
beginCommitOrRollback conn action = mask $ \restore -> do
  runSQL conn "BEGIN ISOLATION LEVEL READ COMMITTED"
  -- Base onException. UnliftIO's masks the handler uninterruptibly.
  result <- restore action `onException` rollbackSafely
  awaitCommit (commitSQL conn)
  pure result
  where
    rollbackSafely :: IO ()
    rollbackSafely = do
      inTx <- connectionInTransaction conn
      when inTx $ void (tryAny (runSQL conn "ROLLBACK"))

-- | Run an action on one connection, with no transaction of its own.
hasqlWithHeldConnection :: (HasPoolState Hasql.Connection m, MonadUnliftIO m) => m a -> m a
hasqlWithHeldConnection = pinConnection
