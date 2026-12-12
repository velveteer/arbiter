# Dead-Letter Queue

A job lands here after its last attempt or a `throwPermanent`
([Error Handling](error-handling.md)).

Log what failed:

```haskell
import Arbiter.Core.Job.DLQ qualified as DLQ

entries <- Arb.listDLQJobs @OrderPayload 50 0  -- limit, offset
for_ entries $ \e ->
  logFailure (DLQ.dlqPrimaryKey e) (Arb.lastError (DLQ.jobSnapshot e))
```

Retry one entry once the bug is fixed:

```haskell
requeued <- Arb.retryFromDLQ @OrderPayload dlqId  -- dlqId is DLQ.dlqPrimaryKey, not the job id
```

After an outage, retry what it killed:

```haskell
count <- Arb.retryDLQFiltered @OrderPayload [Arb.FilterErrorText "connection refused"]
```

Delete entries for good:

```haskell
_ <- Arb.deleteDLQJob @OrderPayload dlqId
_ <- Arb.deleteDLQJobsBatch @OrderPayload dlqIds
```

- A retry restores the whole tree that holds the entry, with attempts and error cleared. An entry whose parent has left the main queue is not restored.
- `retryDLQFiltered []` retries the whole DLQ, oldest first. `retryFromDLQBatch` takes a list of ids. Each tree retries in its own transaction.

> [!IMPORTANT]
> A retry drops the deduplication key. Once a job is in the DLQ, a new insert
> can reuse its [`IgnoreDuplicate`](deduplication.md) key.

## Retention

Entries stay until retried or deleted. Purge them after 30 days:

```haskell
Arb.setQueueDLQRetention "order_queue" (Just (30 * 86400))
Arb.setQueueDLQRetention "order_queue" Nothing  -- keep entries forever
```

The value is shared by every pool and server on the schema. The reaper purges
up to 1000 entries per queue per pass.

The [REST API and admin UI](../rest-api.md) list, retry, bulk retry and delete
entries.

Entry type: [`Arbiter.Core.Job.DLQ` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-DLQ.html).
