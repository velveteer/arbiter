# Arbiter

A PostgreSQL job queue for Haskell. Enqueue in the same transaction as your own
writes:

```haskell
PG.withTransaction conn $ do
  _ <- PG.execute conn "INSERT INTO orders (id, total) VALUES (?, ?)" (orderId, total)
  ArbS.inTransaction @AppRegistry conn "arbiter" $
    Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))
```

- At-least-once delivery with leases, per-group ordering, a [dead-letter queue](features/dead-letter-queue.md) and [archiving](features/archiving.md)
- [Priority](features/priority.md), [deduplication](features/deduplication.md), [cron](features/cron.md) and [job trees](features/job-trees.md) with result fan-in
- Cross-queue [rate limits](features/rate-limiting.md) and [concurrency limits](features/concurrency-limiting.md)
- [Worker pools](worker/configuration.md) woken by [`LISTEN/NOTIFY`](worker/wakeups.md), with [liveness probes](worker/liveness.md)
- [OpenTelemetry](opentelemetry.md), [hooks](worker/hooks.md) and a [REST API with an admin UI](rest-api.md)
