# Dead-Letter Queue

```haskell
import Arbiter.Core.Job.DLQ qualified as DLQ

-- A job lands here after its last attempt or a throwPermanent. Log what failed.
entries <- Arb.listDLQJobs @OrderPayload 50 0  -- limit, offset
for_ entries $ \e ->
  logFailure (DLQ.dlqPrimaryKey e) (Arb.lastError (DLQ.jobSnapshot e))

-- Retry one entry once the bug is fixed
requeued <- Arb.retryFromDLQ @OrderPayload dlqId  -- dlqId is DLQ.dlqPrimaryKey, not the job id

-- After an outage, retry what it killed
count <- Arb.retryDLQFiltered @OrderPayload [Arb.FilterErrorText "connection refused"]

-- Delete entries for good
_ <- Arb.deleteDLQJob @OrderPayload dlqId
_ <- Arb.deleteDLQJobsBatch @OrderPayload dlqIds
```

- A retry restores the whole tree that holds the entry, with attempts and error cleared. An entry whose parent has left the main queue is not restored.
- `retryDLQFiltered []` retries the whole DLQ, oldest first. `retryFromDLQBatch` takes a list of ids. Each tree retries in its own transaction.

> [!IMPORTANT]
> A retry drops the deduplication key. Once a job is in the DLQ, a new insert
> can reuse its [`IgnoreDuplicate`](deduplication.md) key.

## Retention

```haskell
-- Entries stay until retried or deleted. Purge them after 30 days.
Arb.setQueueDLQRetention "order_queue" (Just (30 * 86400))
Arb.setQueueDLQRetention "order_queue" Nothing  -- keep entries forever
```

## Changing a Payload

```haskell
-- Queued and dead-lettered jobs keep the JSON they were written with. Add the new
-- shape as a constructor, and drop the old one once none remain.
data OrderPayload
  = ProcessOrder Int            -- the shape already queued
  | ProcessOrderV2 Int Bool     -- the new shape

-- A payload that no longer decodes dead-letters. Retry it with one that does.
requeued <- Arb.retryFromDLQWithPayload dlqId (ProcessOrderV2 orderId False)
```

The [REST API and admin UI](../rest-api.md) list, retry, bulk retry and delete
entries.

Entry type: [`Arbiter.Core.Job.DLQ` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-DLQ.html).
