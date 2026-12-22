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

-- | Insert jobs under their dedup windows, returning the rows that @insert@ returns. Run it
-- in a transaction.
--
-- 1. Read the open windows, and leave out the jobs that they refuse.
-- 2. Insert the other jobs. The unique index on the dedup key makes one insert of a key
--    wait for another.
-- 3. Start a window for each new job that sets one.
-- 4. A window that opened while the insert waited cannot start again. Delete the job and
--    repeat for the jobs with its key. Step 1 then sees the window.
--
-- A job with another strategy on that key can go in at step 4, with an id after the rest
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
  | Map.null windows = insert jobs
  | otherwise = do
      open <- readOpen
      rows <- insertAny (filter (not . refusedBy open) jobs)
      let newJobs = newJobIds (map describe rows)
          -- A key with an open window can have a new job of another strategy.
          starting = (windows `Map.withoutKeys` open) `Map.restrictKeys` Map.keysSet newJobs
      started <- startWindows starting
      let lost = Map.keysSet starting `Set.difference` started
          isLost = maybe False (`Set.member` lost)
      if Set.null lost
        then pure rows
        else do
          deleteJobs (Map.elems (newJobs `Map.restrictKeys` lost))
          again <- withDedupWindows schemaName tableName describe (filter (isLost . keyOf) jobs) insert
          pure (filter (not . isLost . rowKey . describe) rows <> again)
  where
    windows = firstWindows jobs
    refusedBy open = maybe False ((`Set.member` open) . fst) . windowOf

    readOpen =
      Set.fromList . map fst <$> MA.executeQuery (Tmpl.openDedupWindowsSQL schemaName tableName (Map.keys windows))

    insertAny [] = pure []
    insertAny admitted = insert admitted

    startWindows starting
      | Map.null starting = pure Set.empty
      | otherwise =
          Set.fromList <$> MA.executeQuery (Tmpl.startDedupWindowsSQL schemaName tableName (Map.toAscList starting))

    deleteJobs = void . MA.executeStatement . Tmpl.deleteInsertedJobsSQL schemaName tableName

-- | The window length of each key, in seconds. The first job of a key decides, as it would
-- for sequential inserts. A key whose first job sets no window is absent.
firstWindows :: [JobWrite payload] -> Map.Map Text Int64
firstWindows jobs = Map.mapMaybe id (Map.fromListWith (\_ earliest -> earliest) lengths)
  where
    lengths = [(key, snd <$> windowOf job) | job <- jobs, Just key <- [keyOf job]]

-- | The id of each new row, by dedup key.
newJobIds :: [InsertedRow] -> Map.Map Text Int64
newJobIds rows = Map.fromList [(key, rowId row) | row <- rows, rowIsNew row, Just key <- [rowKey row]]

keyOf :: Job payload key queue insertedAt admission -> Maybe Text
keyOf = fmap dedupKeyText . dedupKey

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
