# Job Trees (Fan-out/Fan-in)

```haskell
import Arbiter.Core.JobTree ((<~~))
import Data.List.NonEmpty qualified as NE

-- Migrate a table in 1000-row chunks in parallel, then report the total
data MigrationJob
  = MigrateChunk [Int64]
  | MigrationComplete
  deriving stock (Generic)
  deriving (ToJSON, FromJSON) via (Generically MigrationJob)

instance Arb.QueuePayload MigrationJob

-- One entry for the whole tree: children and parents share the queue.
type MigrationRegistry = Registry "arbiter" '[ QueueWithResult "migration_queue" MigrationJob (Sum Int) ]

rowIds <- findRowsToMigrate
for_ (NE.nonEmpty (chunksOf 1000 rowIds)) $ \chunks -> do
  -- Left on a dedup conflict at any node, and nothing commits
  result <- Arb.insertJobTree $
    Arb.defaultJob MigrationComplete <~~ fmap (Arb.defaultJob . MigrateChunk) chunks
  case result of
    Left conflict -> liftIO (logConflict conflict)
    Right _ -> pure ()

-- For transactionalWorkerConfig: return the result, throw to fail
handler job = case Arb.payload job of
  MigrateChunk ids -> do
    rowCount <- migrateRows ids
    pure (Sum rowCount)
  -- Runs once every child is acked or dead-lettered
  MigrationComplete -> do
    (Sum total, _dlqFailures) <- Worker.mergedChildResults job
    reportComplete total
    pure (Sum total)
```

## Multi-Level Trees

```haskell
import Arbiter.Core.JobTree (leaf, rollup)
import Data.List.NonEmpty (NonEmpty ((:|)))

tree = rollup (Arb.defaultJob Aggregate)
  ( rollup (Arb.defaultJob (AggregateSection "section-1"))
      (leaf (Arb.defaultJob (ProcessChunk "1a")) :| [leaf (Arb.defaultJob (ProcessChunk "1b"))])
      :| [ rollup (Arb.defaultJob (AggregateSection "section-2"))
             (leaf (Arb.defaultJob (ProcessChunk "2a")) :| []) ]
  )

-- For transactionalWorkerConfig, on a queue with a [Text] result
handler job = case Arb.payload job of
  ProcessChunk name -> pure ["processed: " <> name]
  -- Returns the value for the level above
  AggregateSection name -> do
    (results, dlqFailures) <- Worker.mergedChildResults job
    unless (null dlqFailures) $ Arb.throwDeadLetter (name <> ": has failed children")
    pure results
  Aggregate -> do
    (results, _) <- Worker.mergedChildResults job
    pure results
```

```haskell
-- Abort from any job in the tree. With workerConfig, return:
Worker.CancelTree "upstream gone"     -- deletes the root and every descendant
Worker.CancelBranch "section bad"     -- deletes the job's parent and its descendants

-- With transactionalWorkerConfig, throw:
Arb.throwCancelTree "upstream gone"
Arb.throwCancelBranch "section bad"
```

## Spawning Children at Runtime

```haskell
-- transactionalWorkerConfig: discover chunks, then run again once they finish.
-- Return mempty from a round that spawns. Each spawn deletes the previous round's results.
handler job = do
  (results, _) <- Worker.mergedChildResults job
  chunks <- discoverChunks (Arb.payload job) results
  case NE.nonEmpty chunks of
    Nothing -> do
      saveResults results
      pure results
    Just cs -> do
      -- Last, after all slow work. The lease is not renewed from here to the commit.
      Arb.spawnChildren job (fmap (Arb.defaultJob . ProcessChunk) cs)
      pure mempty
```

```haskell
-- workerConfig: return the children
handler job = do
  (results, _) <- Worker.mergedChildResults job
  chunks <- discoverChunks (Arb.payload job) results
  pure $ case NE.nonEmpty chunks of
    Nothing -> Worker.Commit (results <$ saveResults results)
    Just cs -> Worker.Spawn (fmap (Arb.defaultJob . ProcessChunk) cs)
```

```haskell
-- Batched: Worker.spawn. withDbTransaction holds the children until the batch commits.
batchHandler jobs cbs = Arb.withDbTransaction $ for_ jobs $ \job -> do
  (results, _) <- Worker.mergedChildResults job
  chunks <- discoverChunks (Arb.payload job) results
  case NE.nonEmpty chunks of
    Nothing -> do
      saveResults results
      Worker.ack cbs job
    Just cs -> Worker.spawn cbs job (fmap (Arb.defaultJob . ProcessChunk) cs)
```

> [!IMPORTANT]
> Without `withDbTransaction`, `Worker.spawn` commits at the call. Children can
> run before the handler returns.

Tree builders: [`Arbiter.Core.JobTree` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-JobTree.html).
