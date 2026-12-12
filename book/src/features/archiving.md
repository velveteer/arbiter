# Archiving Completed Jobs

An acked job is deleted. Keep invoices around for a week to audit or re-send:

```haskell
invoice = Arb.defaultJob (SendInvoice orderId)
  & Arb.setArchiveFor (Just (Arb.dayRetention * 7))  -- seconds

-- re-send one from the archive as a fresh job
resent <- Arb.reEnqueueFromArchive @InvoicePayload archiveId
```

- A root's entry holds the handler's [result](results.md). The reaper deletes it when `archiveFor` runs out.
- A re-enqueued job keeps its payload and settings but has no parent. Retry a failed [tree](job-trees.md) from the [dead-letter queue](dead-letter-queue.md).
- The [REST API and admin UI](../rest-api.md) list, re-enqueue and delete archived jobs.

Archive row and queries: [`Arbiter.Core.Job.Archive` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Archive.html).
