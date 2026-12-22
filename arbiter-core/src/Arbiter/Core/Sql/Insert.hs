{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- INSERT fragments derived from a profunctor 'Codec'. The column list, the
-- placeholders, and the parameters all come from one value.
module Arbiter.Core.Sql.Insert
  ( insertFrag
  , batchFrag
  , keyOrderedBatchFrag
  , BatchSource (..)
  , OnHeldKey (..)
  , RowEdit (..)
  , rowEdit
  , editJoin
  ) where

import Data.Text (Text)

import Arbiter.Core.Codec (Codec, cArray, cColumns, cScalar, joinColumns)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query, param, sepBy)
import Arbiter.Core.SqlLiterals (textLiteral)

-- | A single row: @(c1, c2, ...) VALUES (?, ?, ...)@ with one scalar parameter
-- per column, from 'cScalar'.
insertFrag :: Codec s a -> s -> Query ()
insertFrag codec value =
  let columns = columnList codec
      values = sepBy ", " (map param (cScalar codec value))
   in [sql|(${columns}) VALUES (${values})|]

-- | The rows of a batch insert.
data BatchSource = BatchSource
  { batchRows :: Query ()
  , batchOrder :: Text
  -- ^ The @ORDER BY@ that goes after the caller's @WHERE@
  , batchOnHeldKey :: OnHeldKey
  }

-- | What a batch insert does with a row whose dedup key a queued job holds.
data OnHeldKey
  = -- | Skip every such row. Takes no lock on the queued job.
    SkipRow
  | -- | Update the queued job when the row's strategy is replace. Skip any other row.
    ReplaceJob

-- | A batch source: @(c1, ...) SELECT c1, ... FROM (SELECT unnest(?::t1[]) AS c1,
-- ...) src@ with one array parameter per column, from 'cArray'.
batchFrag :: OnHeldKey -> Codec s a -> [s] -> BatchSource
batchFrag onHeldKey codec rows =
  let columns = columnList codec
      unnested = unnestedColumns codec rows
   in BatchSource
        { batchRows = [sql|(${columns}) SELECT ${columns} FROM (SELECT ${unnested}) src|]
        , batchOrder = ""
        , batchOnHeldKey = onHeldKey
        }

-- | One @unnest@ed array parameter per column.
unnestedColumns :: Codec s a -> [s] -> Query ()
unnestedColumns codec rows = sepBy ", " (zipWith unnestCol (cColumns codec) (cArray codec rows))
  where
    unnestCol (name, sqlType) value =
      let arrayParam = param value
       in [sql|unnest(${arrayParam}::${sqlType}[]) AS ${name}|]

-- | 'batchFrag' that inserts in dedup key order, so two batches cannot deadlock on their
-- keys. The ids still follow the input order. Takes the queue table.
keyOrderedBatchFrag :: Text -> OnHeldKey -> Codec s a -> [s] -> BatchSource
keyOrderedBatchFrag tbl onHeldKey codec rows =
  let columns = columnList codec
      unnested = unnestedColumns codec rows
      idSequence = "pg_get_serial_sequence(" <> textLiteral tbl <> ", 'id')::regclass"
   in BatchSource
        { batchRows =
            [sql|
              (id, ${columns})
              SELECT id, ${columns}
              FROM (
                SELECT nextval(${idSequence}) AS id, input.*
                FROM (SELECT ${unnested}) input
              ) src
            |]
        , batchOrder = "ORDER BY src.dedup_key, src.id"
        , batchOnHeldKey = onHeldKey
        }

columnList :: Codec s a -> Text
columnList = joinColumns . map fst . cColumns

-- | Columns a statement reads from a one-row source aliased @edit@ in place of its own.
data RowEdit = RowEdit
  { editColumns :: [Text]
  -- ^ The columns read from @edit@.
  , editSource :: Query ()
  -- ^ The one-row source, aliased @edit@.
  }

-- | A codec's written columns as a 'RowEdit': @(SELECT ?::t1 AS c1, ...) edit@.
rowEdit :: Codec s a -> s -> RowEdit
rowEdit codec value =
  let selected = sepBy ", " (zipWith castAs (cColumns codec) (cScalar codec value))
   in RowEdit {editColumns = map fst (cColumns codec), editSource = [sql|(SELECT ${selected}) edit|]}
  where
    castAs (name, sqlType) columnValue =
      let hole = param columnValue
       in [sql|${hole}::${sqlType} AS ${name}|]

-- | @CROSS JOIN@ an edit's source, or nothing without an edit.
editJoin :: Maybe RowEdit -> Query ()
editJoin = foldMap (\RowEdit {editSource = source} -> [sql|CROSS JOIN ${source}|])
