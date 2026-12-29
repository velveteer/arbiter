# Archiving Completed Jobs

```haskell
import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Job.Archive qualified as Archive

-- An acked job is deleted. Keep invoices a week to audit or re-send.
invoice = Arb.defaultJob (SendInvoice orderId)
  & Arb.setArchiveFor (Just (Arb.dayRetention * 7))

-- Re-send archived invoices as fresh jobs
entries <- Admin.listArchiveJobs InvoicePayload 50 0  -- limit, offset
for_ entries $ \entry ->
  Admin.reEnqueueFromArchive (Archive.archivePrimaryKey entry)
```

- A root's entry holds the handler's [result](results.md). [Maintenance](../worker/maintenance.md) deletes it when `archiveFor` runs out.
- A re-enqueued job keeps its payload and settings but has no parent. Retry a failed [tree](job-trees.md) from the [dead-letter queue](dead-letter-queue.md).
- The [REST API and admin UI](../rest-api.md) list, re-enqueue and delete archived jobs.

Archive row and queries: [`Arbiter.Core.Job.Archive` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Archive.html).
