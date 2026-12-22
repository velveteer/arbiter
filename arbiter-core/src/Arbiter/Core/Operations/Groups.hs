{-# LANGUAGE OverloadedStrings #-}

-- | The refresh of the groups tables.
module Arbiter.Core.Operations.Groups
  ( GroupsCursor (..)
  , GroupsPass (..)
  , refreshGroupsForQueue
  , refreshAllGroups
  , refreshAllGroupsFully
  ) where

import Control.Applicative ((<|>))
import Data.Aeson (FromJSON (..), ToJSON (..), object, withObject, (.:?), (.=))
import Data.Either (fromRight)
import Data.Int (Int64)
import Data.List (unsnoc)
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Maybe (catMaybes)
import Data.Text (Text)
import UnliftIO (tryAny)

import Arbiter.Core.Exceptions (displayEx)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter, withDbTransaction)
import Arbiter.Core.MonadArbiter qualified as MA
import Arbiter.Core.Operations.Sweep (sweepEachQueue)
import Arbiter.Core.Sql.Groups qualified as Tmpl

-- | Where a queue's next groups pass resumes. The summary window and the emptied scan
-- walk the key space independently.
data GroupsCursor = GroupsCursor
  { groupsWindowFrom :: Maybe Text
  -- ^ The last key the summary window reached. 'Nothing' starts at the first key.
  , groupsEmptiedFrom :: Maybe Text
  -- ^ The last key the emptied scan reached. 'Nothing' starts at the first key.
  }
  deriving stock (Eq, Show)

instance ToJSON GroupsCursor where
  toJSON GroupsCursor {groupsWindowFrom = window, groupsEmptiedFrom = emptied} =
    object (catMaybes [("window" .=) <$> window, ("emptied" .=) <$> emptied])

instance FromJSON GroupsCursor where
  parseJSON = withObject "GroupsCursor" $ \obj ->
    GroupsCursor <$> obj .:? "window" <*> obj .:? "emptied"

-- | What one queue's groups pass did: the rows it rewrote, what its missing-summary
-- repair threw, and where the next pass resumes.
data GroupsPass = GroupsPass
  { passRewritten :: Int64
  -- ^ Summary rows the pass rewrote.
  , passRepairError :: Maybe Text
  -- ^ What the missing-summary repair threw.
  , passResume :: Maybe GroupsCursor
  -- ^ Where the next pass resumes. 'Nothing' once both walks have wrapped.
  }

-- | 'Nothing' once both walks have wrapped. The queue starts over at its first key.
resumeCursor :: Maybe Text -> Maybe Text -> Maybe GroupsCursor
resumeCursor Nothing Nothing = Nothing
resumeCursor window emptied = Just GroupsCursor {groupsWindowFrom = window, groupsEmptiedFrom = emptied}

-- | Recompute the groups table from the main queue, over one bounded batch of rows past
-- the resume cursor. Locks the window's groups rows and the emptied ones (FOR UPDATE SKIP LOCKED),
-- then rewrites them, which deletes the emptied. The rewrite and the missing-summary
-- repair each run in their own transaction, or a savepoint inside the caller's. The
-- caller owns any cross-pool coordination (see 'runGatedState' and 'refreshAllGroups').
refreshGroupsForQueue
  :: (MonadArbiter m)
  => SchemaName
  -> TableName
  -> Int
  -- ^ Rows this pass covers.
  -> Maybe GroupsCursor
  -- ^ Resume past these keys, or start at the first.
  -> m GroupsPass
refreshGroupsForQueue schemaName tableName batch resume = do
  (rewritten, windowEnd, nextEmptied) <- withDbTransaction $ do
    window <- MA.executeQuery (Tmpl.groupsWindowSQL schemaName tableName batch cursor)
    emptied <- MA.executeQuery (Tmpl.emptiedWindowSQL schemaName tableName batch emptiedCursor)
    let upper = lastRow window
    locked <- MA.executeQuery (Tmpl.lockGroupsSQL schemaName tableName cursor upper emptied)
    rewrittenCount <-
      if null locked
        then pure 0
        else sum <$> MA.executeQuery (Tmpl.refreshGroupsSQL schemaName tableName locked)
    -- A short emptied batch reached the last emptied key.
    pure (rewrittenCount, upper, if length emptied < batch then Nothing else lastRow emptied)
  repair <-
    tryAny . withDbTransaction $
      MA.executeQuery (Tmpl.insertMissingGroupsSQL schemaName tableName batch cursor windowEnd)
  let repaired = fromRight [] repair
      -- A filled repair batch left keys behind.
      nextWindow = if length repaired >= batch then lastRow (map fst repaired) else windowEnd
  pure
    GroupsPass
      { passRewritten = rewritten + fromIntegral (length (filter snd repaired))
      , passRepairError = either (Just . displayEx) (const Nothing) repair
      , passResume = resumeCursor nextWindow nextEmptied
      }
  where
    cursor = resume >>= groupsWindowFrom
    emptiedCursor = resume >>= groupsEmptiedFrom

-- | The last row, in the order the database returned it.
lastRow :: [a] -> Maybe a
lastRow = fmap snd . unsnoc

-- | Groups rows one refresh transaction recomputes, split across the queues sharing
-- it.
groupsRefreshBatch :: Int
groupsRefreshBatch = 20000

-- | Schema-wide groups refresh over one bounded pass. Under 'runGatedState', one worker
-- pool runs it per interval and every worker pool resumes from the same cursors. Each
-- queue's rewrite and repair run in their own savepoints. One queue's failure leaves
-- the rest. Its row locks stand until the caller's transaction ends. Returns the rows
-- rewritten, the queues that failed or whose repair failed with their errors, and where
-- each queue resumes.
refreshAllGroups
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> Map TableName GroupsCursor
  -- ^ Where the previous pass left off, per queue.
  -> m ((Int64, [(Text, Text)]), Map TableName GroupsCursor)
refreshAllGroups schemaName queues cursors = do
  (refreshed, failed) <- sweepEachQueue one schemaName queues
  let rewritten = sum [passRewritten pass | (_, pass) <- refreshed]
      unrepaired = [(tbl, err) | (tbl, pass) <- refreshed, Just err <- [passRepairError pass]]
      resumed = foldl' (\acc (tbl, pass) -> Map.alter (const (passResume pass)) tbl acc) cursors refreshed
  pure ((rewritten, failed <> unrepaired), resumed)
  where
    perQueue = max 1 (groupsRefreshBatch `div` max 1 (length queues))
    one schema tbl = refreshGroupsForQueue schema tbl perQueue (Map.lookup tbl cursors)

-- | Run 'refreshGroupsForQueue' on each queue at the full batch size until it scans the
-- queue's complete groups table.
refreshAllGroupsFully
  :: (MonadArbiter m)
  => SchemaName
  -> [TableName]
  -> m (Int64, [(Text, Text)])
refreshAllGroupsFully schemaName queues = do
  (walked, failed) <- sweepEachQueue walk schemaName queues
  let unrepaired = [(tbl, err) | (tbl, (_, Just err)) <- walked]
  pure (sum [count | (_, (count, _)) <- walked], failed <> unrepaired)
  where
    walk schema tbl = go 0 Nothing Nothing
      where
        go acc repairError cursor = do
          pass <- refreshGroupsForQueue schema tbl groupsRefreshBatch cursor
          let total = acc + passRewritten pass
              errorYet = repairError <|> passRepairError pass
          maybe (pure (total, errorYet)) (go total errorYet . Just) (passResume pass)
