# Job Results

```haskell
-- Return a report from a sync, and skip storing it when nothing changed
data SyncReport = SyncReport {rowsChanged :: Int, notes :: [Text]}
  deriving stock (Eq, Show, Generic)
  deriving (ToJSON, FromJSON) via (Generically SyncReport)

-- mergedChildResults combines children's reports with <>
instance Semigroup SyncReport where
  a <> b = SyncReport (rowsChanged a + rowsChanged b) (notes a <> notes b)

type SyncRegistry = Registry "arbiter" '[ QueueWithResult "sync_queue" SyncPayload (Maybe SyncReport) ]

syncHandler :: Arb.JobRead SyncPayload -> ArbS.SimpleDb SyncRegistry IO (Maybe SyncReport)
syncHandler job = do
  report <- runSync (Arb.payload job)
  pure $ if rowsChanged report == 0 then Nothing else Just report  -- Nothing stores nothing

-- workerConfig handlers
pure (Worker.Done (Just report))

-- Batched handlers
Worker.ackWith cbs job (Just report)

-- With no worker: claim up to 10 jobs for 60 seconds, then ack each one
jobs <- Arb.claimNextVisibleJobs SyncPayload 10 60
for_ jobs $ \job -> Arb.ackJobWith job (Just report)

-- A parent reads its children's results
(total, dlqFailures) <- Worker.mergedChildResults job  -- merged with <>
(perChild, dlqFailures) <- Worker.childResults job     -- one Either per child
```

| Job | Its result goes to |
| --- | --- |
| child | its parent |
| root (a job with no parent) with `setArchiveFor` | its [archive](archiving.md) entry |
| root | nowhere |

Examples: [Job Trees](job-trees.md).
