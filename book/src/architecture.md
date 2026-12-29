# Architecture

Every worker pool claims jobs from PostgreSQL. There is no broker and no leader.

Delivery is at least once. An ack commits with the writes in its transaction.
Side effects outside it must be idempotent.

<svg class="arb-diagram" viewBox="0 0 760 300" role="img" aria-label="A job moves from queued to in flight. From there it is acked, retried back to queued, or dead-lettered."><defs><marker id="arb-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="currentColor"/></marker></defs><g class="arb-node"><rect x="20" y="120" width="160" height="56" rx="8"/><text x="100" y="144">Queued</text><text x="100" y="162" class="arb-sub">visible now or later</text></g><g class="arb-node arb-active"><rect x="290" y="120" width="180" height="56" rx="8"/><text x="380" y="144">In flight</text><text x="380" y="162" class="arb-sub">hidden, heartbeating</text></g><g class="arb-node"><rect x="580" y="120" width="160" height="56" rx="8"/><text x="660" y="144">Acked</text><text x="660" y="162" class="arb-sub">archived if enabled</text></g><g class="arb-node"><rect x="290" y="16" width="180" height="48" rx="8"/><text x="380" y="45">Retry, after backoff</text></g><g class="arb-node arb-terminal"><rect x="290" y="232" width="180" height="48" rx="8"/><text x="380" y="261">Dead-letter queue</text></g><g class="arb-edge"><path d="M 180 148 L 282 148" marker-end="url(#arb-arrow)"/><text x="231" y="139">claim</text><path d="M 470 148 L 572 148" marker-end="url(#arb-arrow)"/><text x="521" y="139">success</text><path d="M 380 120 L 380 72" marker-end="url(#arb-arrow)"/><text x="392" y="100" text-anchor="start">retryable</text><path d="M 290 40 L 100 40 L 100 112" marker-end="url(#arb-arrow)"/><path d="M 380 176 L 380 224" marker-end="url(#arb-arrow)"/><text x="398" y="199" text-anchor="start">attempts spent, or permanent</text><path d="M 290 256 L 60 256 L 60 184" marker-end="url(#arb-arrow)" stroke-dasharray="4 4"/><text x="175" y="273">retry from the DLQ</text><path d="M 300 176 C 250 212, 200 212, 155 182" marker-end="url(#arb-arrow)"/><text x="228" y="216">lease expired, or released</text></g></svg>

## Lifecycle

```haskell
-- workerConfig: the returned outcome settles the job
handler job = do
  charge <- liftIO $ chargeCard (Arb.payload job)
  pure $ case charge of
    Charged receipt -> Worker.Commit (saveReceipt receipt)  -- acked, in one transaction with the write
    GatewayTimeout -> Worker.Retry "timeout"                -- retried after backoff
    Declined -> Worker.DeadLetter "declined"                -- dead-lettered
```

- A retry on the last attempt also dead-letters.
- Dead-lettered jobs move to the [dead-letter queue](features/dead-letter-queue.md) (DLQ).
- Rate and concurrency limits apply at claim, across every pool, process and [REST](rest-api.md) client.
- `transactionalWorkerConfig` runs the whole handler as a `Commit`, and settles by return or throw. Use it for database work.

## Group Ordering

```haskell
-- One account's events apply in order. Other accounts run in parallel.
_ <- Arb.insertJob (Arb.defaultGroupedJob "account-42" (Deposit 100))
_ <- Arb.insertJob (Arb.defaultGroupedJob "account-42" (Withdraw 50))
```

```haskell
-- Later jobs in the group wait while the first is in flight, waiting for a retry, rate
-- limited, or held by a full concurrency key. A job scheduled for later at insert does
-- not hold the group.
_ <- Arb.insertJob (Arb.setNotVisibleUntil (Just later) (Arb.defaultGroupedJob "account-42" Reconcile))
```

```haskell
pure (Worker.RetryAfter 60 "busy")  -- the group waits for this job
pure (Worker.ReleaseAfter 60)       -- the group's next job can run first
```
