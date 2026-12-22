{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Dedup window SQL templates.
module Arbiter.Core.Sql.DedupWindows
  ( openDedupWindowsSQL
  , keyHoldersSQL
  , startDedupWindowsSQL
  , deleteInsertedJobsSQL
  , purgeDedupWindowsSQL
  ) where

import Data.Int (Int64)
import Data.Text (Text)
import Data.Time (UTCTime)

import Arbiter.Core.DedupWindows (arbiterDedupWindowsTable)
import Arbiter.Core.Job.Schema (SchemaName, TableName, jobQueueTable)
import Arbiter.Core.Sql.QQ (sql)
import Arbiter.Core.Sql.Query (Query)
import Arbiter.Core.SqlLiterals (intLiteral)

-- | The given keys whose windows are open, with the end of each window. Takes no lock.
openDedupWindowsSQL :: SchemaName -> TableName -> [Text] -> Query (Text, UTCTime)
openDedupWindowsSQL schemaName tableName keys =
  let windows = arbiterDedupWindowsTable schemaName
   in [sql|
        SELECT @{dedup_key :: CText}, @{expires_at :: CTimestamptz} FROM ${windows}
        WHERE queue_name = #{tableName :: CText}
          AND dedup_key = ANY(#{keys :: [CText]}::text[])
          AND expires_at > clock_timestamp()
      |]

-- | The given keys that a queued job holds, with the id of the job.
keyHoldersSQL :: SchemaName -> TableName -> [Text] -> Query (Text, Int64)
keyHoldersSQL schemaName tableName keys =
  let tbl = jobQueueTable schemaName tableName
   in [sql|
        SELECT @{dedup_key :: CText}, @{id :: CInt8} FROM ${tbl}
        WHERE dedup_key = ANY(#{keys :: [CText]}::text[])
      |]

-- | Start a window for each distinct key and its length in seconds. Returns the keys
-- started. A key whose window is open is left out. The caller has inserted a job with each
-- key, so no other transaction is starting a window on it. A purge can still hold the row
-- of an ended window. The statement waits for that row before it reads the clock, so the
-- window keeps its full length.
startDedupWindowsSQL :: SchemaName -> TableName -> [(Text, Int64)] -> Query Text
startDedupWindowsSQL schemaName tableName starting =
  let windows = arbiterDedupWindowsTable schemaName
      keys = map fst starting
      lengths = map snd starting
   in [sql|
        WITH ended AS MATERIALIZED (
          SELECT 1 FROM ${windows}
          WHERE queue_name = #{tableName :: CText}
            AND dedup_key = ANY(#{keys :: [CText]}::text[])
          FOR UPDATE
        )
        INSERT INTO ${windows} AS held (queue_name, dedup_key, expires_at)
        SELECT #{tableName :: CText}, starting.dedup_key, clock_timestamp() + starting.secs * interval '1 second'
        FROM (SELECT count(*) FROM ended) AS waited
        CROSS JOIN unnest(#{keys :: [CText]}::text[], #{lengths :: [CInt8]}::bigint[]) AS starting(dedup_key, secs)
        ON CONFLICT (queue_name, dedup_key) DO UPDATE SET expires_at = EXCLUDED.expires_at
        WHERE held.expires_at <= clock_timestamp()
        RETURNING @{dedup_key :: CText}
      |]

-- | Delete jobs that this transaction inserted.
deleteInsertedJobsSQL :: SchemaName -> TableName -> [Int64] -> Query ()
deleteInsertedJobsSQL schemaName tableName jobIds =
  let tbl = jobQueueTable schemaName tableName
   in [sql|DELETE FROM ${tbl} WHERE id = ANY(#{jobIds :: [CInt8]}::bigint[])|]

-- | Delete a bounded batch of the windows that have ended. Skips a row that an insert has
-- locked, so it cannot deadlock with a batch.
purgeDedupWindowsSQL :: SchemaName -> Int -> Query ()
purgeDedupWindowsSQL schemaName limit =
  let windows = arbiterDedupWindowsTable schemaName
      lim = intLiteral limit
   in [sql|
        DELETE FROM ${windows}
        WHERE ctid IN (
          SELECT ctid FROM ${windows}
          WHERE expires_at <= NOW()
          LIMIT ${lim}
          FOR UPDATE SKIP LOCKED
        )
      |]
