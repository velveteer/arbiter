{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}

-- | Atomic parent-child job trees. Children run first. Their suspended finalizer
-- becomes claimable when no children remain in the main queue.
-- Child results are transient and are deleted when the finalizer is acked.
-- Finalizers must persist any results that need to outlive the tree.
module Arbiter.Core.JobTree
  ( -- * Tree type
    JobTree

    -- * Smart constructors
  , leaf
  , rollup

    -- * Operators
  , (<~~)

    -- * Interpreter
  , insertJobTree
  , TreeConflict (..)
  ) where

import Control.Exception (Exception)
import Control.Monad (void, when, zipWithM)
import Data.Aeson (Object, Value (..))
import Data.Function (on)
import Data.Int (Int64)
import Data.List.NonEmpty (NonEmpty (..))
import Data.List.NonEmpty qualified as NE
import Data.Maybe (isNothing, mapMaybe)
import Data.Set qualified as Set
import Data.Text (Text)
import UnliftIO (IORef, newIORef, readIORef, writeIORef)
import UnliftIO.Exception qualified as UE

import Arbiter.Core.Exceptions (throwInternal)
import Arbiter.Core.Job.Insert (InsertResult (..), SkipReason)
import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.Job.Types (JobId (..), JobRead, JobWrite, QueuePayload, dedupKey, groupKey, primaryKey)
import Arbiter.Core.MonadArbiter (MonadArbiter (..))
import Arbiter.Core.Operations qualified as Ops
import Arbiter.Core.Sql.Groups qualified as Tmpl
import Arbiter.Core.Trace (markSpanError, withPublishSpan)

-- | The job whose dedup key stopped a tree insert, and why. A
-- 'Arbiter.Core.Job.Insert.HeldByJob' id can be that of another job in the same tree,
-- which rolled back with it.
data TreeConflict payload = TreeConflict
  { conflictJob :: JobWrite payload
  , conflictReason :: SkipReason payload
  }
  deriving stock (Eq, Show)

-- | Aborts a tree insertion transaction. 'insertJobTree' catches it and returns the
-- conflict it recorded.
data TreeInsertFailed = TreeInsertFailed
  deriving stock (Show)
  deriving anyclass (Exception)

-- | A tree of jobs. Leaves are single jobs. Finalizers are parents with
-- children that run immediately while the parent waits for completion.
data JobTree payload
  = -- | A single job with no children.
    Leaf (JobWrite payload)
  | -- | A finalizer job with children. The finalizer is suspended until no child
    -- of it is left in the main queue. Then it becomes claimable for a completion round.
    Finalizer (JobWrite payload) (NonEmpty (JobTree payload))

-- | A single job with no children.
leaf :: JobWrite payload -> JobTree payload
leaf = Leaf

-- | A finalizer running once no child of it is left in the main queue. Nested rollups
-- do not merge on their own. An intermediate finalizer returns the merged value for
-- results to travel upward.
--
-- @
-- rollup (defaultJob root)
--   ( leaf (defaultJob leaf1)
--   :| [leaf (defaultJob leaf2)]
--   )
-- @
rollup :: JobWrite payload -> NonEmpty (JobTree payload) -> JobTree payload
rollup = Finalizer

-- | The empty rollup snapshot @{}@ every finalizer is inserted with. A non-null snapshot
-- marks a job as a finalizer. The value is overwritten with the merged child results
-- before a DLQ move.
emptyState :: Value
emptyState = Object (mempty :: Object)

-- | Infix 'rollup' for leaf-only children.
--
-- @
-- defaultJob reducer \<~~ (defaultJob mapper1 :| [defaultJob mapper2])
-- @
(<~~) :: JobWrite payload -> NonEmpty (JobWrite payload) -> JobTree payload
parent <~~ children = Finalizer parent (fmap Leaf children)

infixr 6 <~~

-- | Insert a 'JobTree' in one transaction, returning every inserted job in pre-order.
-- @Left@ on the first dedup conflict, with nothing committed. Application code uses
-- 'Arbiter.Core.HighLevel.insertJobTree'.
insertJobTree
  :: forall m payload
   . (MonadArbiter m, QueuePayload payload)
  => SchemaName
  -> TableName
  -> JobTree payload
  -> m (Either (TreeConflict payload) (NonEmpty (JobRead payload)))
insertJobTree schemaName tableName tree =
  withPublishSpan tableName (treeWrites tree) $ do
    -- The conflict behind a 'TreeInsertFailed'.
    conflict <- newIORef Nothing
    inserted <- UE.try $ do
      stamp <- Ops.traceStamp
      -- A finalizer root waits suspended for its children.
      withDbTransaction $ do
        lockGroups
        go conflict stamp Nothing (not (isLeaf tree)) tree
    case inserted of
      Right jobs -> pure (Right jobs)
      Left TreeInsertFailed -> do
        markSpanError "insertJobTree: dedup conflict"
        readIORef conflict >>= maybe (throwInternal "insertJobTree: no conflict recorded") (pure . Left)
  where
    -- Lock the tree's groups in key order. A tree with a keyed job skips this, because an
    -- insert takes its dedup key before its group.
    lockGroups :: m ()
    lockGroups =
      when (Set.size groups > 1 && all (isNothing . dedupKey) (treeWrites tree))
        $ void
        $ executeStatement (Tmpl.lockGroupKeysSQL schemaName tableName (Set.toAscList groups))

    groups :: Set.Set Text
    groups = Set.fromList (mapMaybe groupKey (treeWrites tree))

    isLeaf :: JobTree payload -> Bool
    isLeaf (Leaf _) = True
    isLeaf _ = False

    treeWrites :: JobTree payload -> [JobWrite payload]
    treeWrites (Leaf job) = [job]
    treeWrites (Finalizer job children) = job : foldMap treeWrites children

    orConflict :: IORef (Maybe (TreeConflict payload)) -> JobWrite payload -> InsertResult payload -> m (JobRead payload)
    orConflict conflict jobW result = case result of
      Inserted job -> pure job
      Replaced job -> pure job
      Skipped reason -> do
        writeIORef conflict (Just (TreeConflict jobW reason))
        UE.throwIO TreeInsertFailed

    go
      :: IORef (Maybe (TreeConflict payload))
      -> Ops.TraceStamp payload
      -> Maybe Int64
      -- \^ Parent primary key (Nothing for root)
      -> Bool
      -- \^ Whether this node should be inserted suspended
      -> JobTree payload
      -> m (NonEmpty (JobRead payload))
    go conflict stamp mParentId susp (Leaf jobW) = do
      inserted <-
        Ops.insertJobTreeNodeStamped schemaName tableName stamp mParentId Nothing susp jobW
          >>= orConflict conflict jobW
      pure (inserted :| [])
    go conflict stamp mParentId susp (Finalizer jobW children) = do
      inserted <-
        Ops.insertJobTreeNodeStamped schemaName tableName stamp mParentId (Just emptyState) susp jobW
          >>= orConflict conflict jobW
      let runs = NE.groupBy ((==) `on` isLeaf) children
      descendants <- concat <$> traverse (insertRun (unJobId (primaryKey inserted))) runs
      pure (inserted :| descendants)
      where
        -- Batch adjacent leaves. Nested trees keep their position.
        insertRun parentPK run@(Leaf _ :| _) = do
          let leafWrites = [job | Leaf job <- NE.toList run]
          results <- Ops.insertJobTreeLeavesStamped schemaName tableName stamp parentPK leafWrites
          zipWithM (orConflict conflict) leafWrites results
        insertRun parentPK subTrees =
          concatMap NE.toList <$> traverse (go conflict stamp (Just parentPK) True) (NE.toList subTrees)
