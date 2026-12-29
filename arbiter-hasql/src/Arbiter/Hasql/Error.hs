{-# LANGUAGE OverloadedStrings #-}

-- | The exception for a failed hasql statement.
module Arbiter.Hasql.Error
  ( HasqlError (..)
  , orThrowHasql
  ) where

import Control.Exception (Exception (..), throwIO)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import Hasql.Errors qualified as Errors

-- | Thrown when a statement fails. It carries no SQL and no parameter
-- list. The server's message can quote a value that the server rejected.
data HasqlError = HasqlError
  { sqlState :: Maybe Text
  -- ^ The server's SQLSTATE. 'Nothing' for a failure the server did not report, such as a
  -- lost connection or a row that does not decode.
  , sqlMessage :: Text
  -- ^ The server's primary message, or hasql's description of the failure.
  }
  deriving stock (Eq, Show)

instance Exception HasqlError where
  displayException err =
    T.unpack $ "hasql error" <> foldMap (\code -> " " <> code) (sqlState err) <> ": " <> sqlMessage err

-- | The 'Right' value, or a thrown 'HasqlError'. For the result of @Hasql.use@.
orThrowHasql :: (Errors.IsError err) => Either err a -> IO a
orThrowHasql = either (throwIO . toHasqlError) pure

toHasqlError :: (Errors.IsError err) => err -> HasqlError
toHasqlError err =
  HasqlError
    { sqlState = Errors.toSqlState err
    , sqlMessage = fromMaybe described (lookup "message" details)
    }
  where
    details = Errors.toDetails err
    described = T.intercalate ", " (Errors.toMessage err : [key <> ": " <> value | (key, value) <- details, key `elem` shownDetails])

-- | The details that describe a failure without the statement's text or parameters.
shownDetails :: [Text]
shownDetails =
  [ "reason"
  , "rowIndex"
  , "columnIndex"
  , "expected"
  , "actual"
  , "expectedOid"
  , "actualOid"
  , "expectedMin"
  , "expectedMax"
  , "missingTypes"
  ]
