# Dead-Letter Queue

The dead-letter queue (DLQ) holds failed jobs that do not retry on their own.

```haskell
import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Job.DLQ qualified as DLQ

-- A job lands here after its last attempt, a DeadLetter or a throwDeadLetter. Log what failed.
entries <- Admin.listDLQJobs OrderPayload 50 0  -- limit, offset
for_ entries $ \entry -> do
  let job = DLQ.jobSnapshot entry
  -- Payloads come back as stored. Left when one no longer decodes.
  logFailure (DLQ.dlqPrimaryKey entry) (Arb.decodeStored (Arb.payload job)) (Arb.lastError job)

-- Retry one entry once the bug is fixed
requeued <- Admin.retryFromDLQ (DLQ.dlqPrimaryKey entry)

-- After an outage, retry what it killed
count <- Admin.retryDLQFiltered OrderPayload [Admin.FilterErrorText "connection refused"]
count <- Admin.retryDLQFiltered OrderPayload []  -- everything, oldest first
count <- Admin.retryFromDLQBatch (map DLQ.dlqPrimaryKey entries)

-- Delete entries for good
_ <- Admin.deleteDLQJob (DLQ.dlqPrimaryKey entry)
_ <- Admin.deleteDLQJobsBatch (map DLQ.dlqPrimaryKey entries)
```

- A retry clears attempts and error, and restores the entry's whole tree in one transaction.
- An entry whose parent is also in the DLQ is restored with its parent. An entry whose
  parent is in neither place is not restored.

> [!IMPORTANT]
> A retry drops the deduplication key. Once a job is in the DLQ, a new insert
> can reuse its [`IgnoreDuplicate`](deduplication.md) key.

## Retention

```haskell
-- Entries stay until retried or deleted. Purge them after 30 days.
Admin.setQueueDLQRetention OrderPayload (Just (30 * 86400))
Admin.setQueueDLQRetention OrderPayload Nothing  -- keep entries forever
```

A purge keeps a child whose parent is still in the queue, because the parent reads its error.

## Retrying With a New Payload

```haskell
-- Fix the payload that killed the job, then retry the entry with it. retryFromDLQ
-- throws for a payload that no longer decodes.
requeued <- Admin.retryFromDLQWithPayload (DLQ.dlqPrimaryKey entry) (ProcessOrder correctedOrderId)
```

The [REST API and admin UI](../rest-api.md) list, retry, bulk retry and delete
entries.

Entry type: [`Arbiter.Core.Job.DLQ` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-DLQ.html).
