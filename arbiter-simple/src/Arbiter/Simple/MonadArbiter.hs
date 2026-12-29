{-# LANGUAGE OverloadedStrings #-}

-- | postgresql-simple primitives for writing a custom
-- 'Arbiter.Core.MonadArbiter.MonadArbiter' instance.
--
-- A handler runs its own queries on the current transaction's connection with
-- 'Arbiter.Simple.SimpleDb.withConn':
--
-- @
-- import Arbiter.Core qualified as Arb
-- import Arbiter.Simple qualified as ArbS
--
-- instance Arb.MonadArbiter MyApp where
--   type RegistryOf MyApp = MyRegistry
--   executeQuery             = ArbS.simpleExecuteQuery
--   executeStatement         = ArbS.simpleExecuteStatement
--   withDbTransaction        = ArbS.simpleWithDbTransaction
--   withHeldConnection       = ArbS.simpleWithHeldConnection
--   getListener              = asks appListener
-- @
--
-- The primitives also need a @HasPoolState Connection MyApp@ instance. See
-- 'Arbiter.Simple.SimpleDb.HasPoolState'.
module Arbiter.Simple.MonadArbiter
  ( -- * MonadArbiter implementation
    simpleExecuteQuery
  , simpleExecuteStatement
  , simpleWithDbTransaction
  , simpleWithHeldConnection
  ) where

import Arbiter.Core.Backend
  ( HasPoolState
  , TransactionState (..)
  , awaitCommit
  , pinConnection
  , withConn
  , withSavepointTransaction
  )
import Arbiter.Core.MonadArbiter
  ( Col (..)
  , NullCol (..)
  , ParamType (..)
  , Piece (..)
  , SomeParam (..)
  , Stored (..)
  , runCodec
  , storedBytes
  )
import Arbiter.Core.MonadArbiter qualified as MA
import Control.Exception (catch, mask, onException, throwIO)
import Control.Monad (void)
import Control.Monad.IO.Class (liftIO)
import Data.ByteString (ByteString)
import Data.Int (Int64)
import Data.Text qualified as T
import Data.Text.Encoding qualified as TE
import Database.PostgreSQL.LibPQ qualified as PQ
import Database.PostgreSQL.Simple (Connection)
import Database.PostgreSQL.Simple qualified as PG
import Database.PostgreSQL.Simple.FromField (FromField (..), ResultError (..), returnError, typeOid)
import Database.PostgreSQL.Simple.FromRow (RowParser, field)
import Database.PostgreSQL.Simple.Internal (withConnection)
import Database.PostgreSQL.Simple.ToField (Action (..), ToField (..), toField)
import Database.PostgreSQL.Simple.Transaction (IsolationLevel (ReadCommitted), beginLevel, commit, rollback)
import Database.PostgreSQL.Simple.TypeInfo.Static qualified as TI
import Database.PostgreSQL.Simple.Types (PGArray (..), Query (..))
import UnliftIO (MonadUnliftIO, tryAny)

-- | Run a query, decoding rows.
simpleExecuteQuery
  :: (HasPoolState Connection m, MonadUnliftIO m)
  => MA.Query a
  -> m [a]
simpleExecuteQuery query =
  runSplit (PG.queryWith_ parser) (PG.queryWith parser) query
  where
    parser = runCodec interpretNullCol (MA.qDecode query)

-- | Run a statement, returning rows affected.
simpleExecuteStatement
  :: (HasPoolState Connection m, MonadUnliftIO m)
  => MA.Query a
  -> m Int64
simpleExecuteStatement = runSplit PG.execute_ PG.execute

-- | Run a query on a pooled connection. The first runner takes a query with no
-- parameters. The second takes the encoded parameters.
runSplit
  :: (HasPoolState Connection m, MonadUnliftIO m)
  => (Connection -> Query -> IO r)
  -> (Connection -> Query -> [Action] -> IO r)
  -> MA.Query a
  -> m r
runSplit bare withParams query = do
  MA.refuseNul params
  withConn $ \conn -> liftIO $ run conn `catch` (throwIO . withoutDetail)
  where
    params = MA.qParams query
    run conn
      | null params = bare conn (toQuery (MA.qSql query))
      | otherwise = withParams conn (toQuery (foldMap placeholder (MA.qPieces query))) (map someParamToAction params)
    toQuery = Query . TE.encodeUtf8
    placeholder Hole = "?"
    placeholder (Lit literal) = T.replace "?" "??" literal

-- | The error without the server's detail line, which can quote the row's values.
withoutDetail :: PG.SqlError -> PG.SqlError
withoutDetail err = err {PG.sqlErrorDetail = ""}

interpretNullCol :: NullCol a -> RowParser a
interpretNullCol (NotNull _ col) = withColField col (\from _ -> from <$> field)
interpretNullCol (Nullable _ col) = withColField col (\from _ -> fmap from <$> field)

-- | Transaction bracket at @READ COMMITTED@, whatever the session's default. Nests via
-- savepoints.
simpleWithDbTransaction
  :: (HasPoolState Connection m, MonadUnliftIO m)
  => m a
  -> m a
simpleWithDbTransaction =
  withSavepointTransaction
    (\conn sql -> void (PG.execute_ conn (Query sql)))
    transactionState
    beginCommitOrRollback
  where
    transactionState conn = judge <$> withConnection conn PQ.transactionStatus
    judge = \case
      PQ.TransInError -> TransactionAborted
      PQ.TransIdle -> TransactionEnded
      _ -> TransactionOpen

beginCommitOrRollback :: Connection -> IO a -> IO a
beginCommitOrRollback conn action = mask $ \restore -> do
  beginLevel ReadCommitted conn
  result <- restore action `onException` rollbackSafely
  awaitCommit (commit conn)
  pure result
  where
    rollbackSafely = void (tryAny (rollback conn))

-- | Run an action on one connection, with no transaction of its own.
simpleWithHeldConnection :: (HasPoolState Connection m, MonadUnliftIO m) => m a -> m a
simpleWithHeldConnection = pinConnection

someParamToAction :: SomeParam -> Action
someParamToAction (SomeParam (PScalar col) value) = withColField col (\_ to -> toField (to value))
someParamToAction (SomeParam (PNullable col) value) = withColField col (\_ to -> toField (to <$> value))
someParamToAction (SomeParam (PArray col) value) = withColField col (\_ to -> toField (PGArray (map to value)))
someParamToAction (SomeParam (PNullArray col) value) = withColField col (\_ to -> toField (PGArray (map (fmap to) value)))

-- | The field instances for a column, with raw JSON carried as 'RawJson'.
withColField :: Col a -> (forall b. (FromField b, ToField b) => (b -> a) -> (a -> b) -> r) -> r
withColField CInt4 k = k id id
withColField CInt8 k = k id id
withColField CText k = k id id
withColField CBool k = k id id
withColField CTimestamptz k = k id id
withColField CJsonb k = k id id
withColField CStored k = k (\(RawJson bytes) -> Stored bytes) (RawJson . storedBytes)
withColField CFloat8 k = k id id
withColField CUuid k = k id id

-- | JSON bytes passed through a @json@ or @jsonb@ column without parsing.
newtype RawJson = RawJson ByteString

instance FromField RawJson where
  fromField f mdata
    | typeOid f /= TI.jsonbOid && typeOid f /= TI.jsonOid = returnError Incompatible f ""
    | otherwise = maybe (returnError UnexpectedNull f "") (pure . RawJson) mdata

instance ToField RawJson where
  toField (RawJson bytes) = Escape bytes
