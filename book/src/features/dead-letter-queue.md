# Dead-Letter Queue

```haskell
import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Job.DLQ qualified as DLQ

-- A job lands here after its last attempt or a throwPermanent. Log what failed.
entries <- Admin.listDLQJobs @OrderPayload 50 0  -- limit, offset
for_ entries $ \e -> do
  let job = DLQ.jobSnapshot e
  -- Payloads come back as stored. Left when one no longer decodes.
  logFailure (DLQ.dlqPrimaryKey e) (Arb.decodeStored (Arb.payload job)) (Arb.lastError job)

-- Retry one entry once the bug is fixed
requeued <- Admin.retryFromDLQ @OrderPayload dlqId  -- dlqId is DLQ.dlqPrimaryKey, not the job id

-- After an outage, retry what it killed
count <- Admin.retryDLQFiltered @OrderPayload [Admin.FilterErrorText "connection refused"]

-- Delete entries for good
_ <- Admin.deleteDLQJob @OrderPayload dlqId
_ <- Admin.deleteDLQJobsBatch @OrderPayload dlqIds
```

- A retry restores the whole tree that holds the entry, with attempts and error cleared. An entry whose parent has left the main queue is not restored.
- `retryDLQFiltered []` retries the whole DLQ, oldest first. `retryFromDLQBatch` takes a list of ids. Each tree retries in its own transaction.

> [!IMPORTANT]
> A retry drops the deduplication key. Once a job is in the DLQ, a new insert
> can reuse its [`IgnoreDuplicate`](deduplication.md) key.

## Retention

```haskell
-- Entries stay until retried or deleted. Purge them after 30 days.
Admin.setQueueDLQRetention @OrderPayload (Just (30 * 86400))
Admin.setQueueDLQRetention @OrderPayload Nothing  -- keep entries forever
```

## Retrying With a New Payload

```haskell
-- Fix the payload that killed the job, then retry the entry with it
requeued <- Admin.retryFromDLQWithPayload dlqId (ProcessOrder correctedOrderId)
```

The [REST API and admin UI](../rest-api.md) list, retry, bulk retry and delete
entries.

Entry type: [`Arbiter.Core.Job.DLQ` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-DLQ.html).
