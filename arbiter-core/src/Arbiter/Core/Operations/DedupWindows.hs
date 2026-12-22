-- | Dedup windows, which hold a key after its job is gone.
module Arbiter.Core.Operations.DedupWindows
  ( withDedupWindows
  , InsertedRow (..)
  , windowOf
  , purgeDedupWindows
  ) where

import Control.Monad (void)
import Data.Int (Int64)
import Data.Map.Strict qualified as Map
import Data.Maybe (mapMaybe)
import Data.Set qualified as Set
import Data.Text (Text)

import Arbiter.Core.Job.Dedup (dedupKeyText, dedupWindow)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (Job, JobWrite, dedupKey)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Sql.DedupWindows qualified as Tmpl

-- | What a dedup window needs from an inserted row.
data InsertedRow = InsertedRow
  { rowId :: Int64
  , rowKey :: Maybe Text
  , rowIsNew :: Bool
  -- ^ Not a job that a replace key updated in place
  }

-- | Insert jobs under their dedup windows. Run it in a transaction.
--
-- A job goes in first, and its window starts after. The unique index on the dedup key
-- then makes one insert of a key wait for another, and a window always has a job that
-- started it. A window counts for the first job of its key, as it would for sequential
-- inserts. The insert gets the jobs whose windows are not open and returns the rows.
--
-- When a window opens while the insert waits, the new job is deleted and its key goes
-- again. A job with another strategy on that key can then go in, with an id after the rest
-- of the batch.
withDedupWindows
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> (row -> InsertedRow)
  -> [JobWrite payload]
  -> ([JobWrite payload] -> m [row])
  -> m [row]
withDedupWindows schemaName tableName describe jobs insert
  | Map.null wanted = insert jobs
  | otherwise = do
      open <- Set.fromList . map fst <$> MA.executeQuery (Tmpl.openDedupWindowsSQL schemaName tableName (Map.keys wanted))
      let admitted = filter (maybe True ((`Set.notMember` open) . fst) . windowOf) jobs
      inserted <- if null admitted then pure [] else insert admitted
      let new = Map.fromList [(key, rowId row) | row <- map describe inserted, rowIsNew row, Just key <- [rowKey row]]
          starting = (wanted `Map.withoutKeys` open) `Map.restrictKeys` Map.keysSet new
      started <-
        if Map.null starting
          then pure Set.empty
          else Set.fromList <$> MA.executeQuery (Tmpl.startDedupWindowsSQL schemaName tableName (Map.toAscList starting))
      -- A window opened while the insert waited. Its key goes again, and now sees it.
      let late = (new `Map.restrictKeys` Map.keysSet starting) `Map.withoutKeys` started
          isLate = maybe False (`Map.member` late)
      if Map.null late
        then pure inserted
        else do
          void $ MA.executeStatement (Tmpl.deleteInsertedJobsSQL schemaName tableName (Map.elems late))
          again <- withDedupWindows schemaName tableName describe (filter (isLate . keyOf) jobs) insert
          pure (filter (not . isLate . rowKey . describe) inserted <> again)
  where
    keyOf = fmap dedupKeyText . dedupKey
    wanted = Map.mapMaybe id (Map.fromListWith (\_ earliest -> earliest) (mapMaybe keyed jobs))
    keyed job = (\dedup -> (dedupKeyText dedup, snd <$> dedupWindow dedup)) <$> dedupKey job

-- | The dedup key and window length of a job that sets one.
windowOf :: Job payload key queue insertedAt admission -> Maybe (Text, Int64)
windowOf job = dedupKey job >>= dedupWindow

-- | Delete the windows that have ended, returning the number deleted. Each statement
-- deletes a bounded batch, so it stays inside a statement timeout. An insert that starts a
-- window again waits for the whole pass, so a pass has a bounded number of statements. A
-- larger backlog is left for the next pass.
purgeDedupWindows :: forall m. (MonadArbiter m) => SchemaName -> m Int64
purgeDedupWindows schemaName = go windowPurgeStatements 0
  where
    go :: Int -> Int64 -> m Int64
    go 0 total = pure total
    go left !total = do
      deleted <- MA.executeStatement (Tmpl.purgeDedupWindowsSQL schemaName windowPurgeBatch)
      if deleted < fromIntegral windowPurgeBatch then pure (total + deleted) else go (left - 1) (total + deleted)

-- | Cap on statements in one pass.
windowPurgeStatements :: Int
windowPurgeStatements = 10

-- | Cap on windows deleted by one statement.
windowPurgeBatch :: Int
windowPurgeBatch = 10000
