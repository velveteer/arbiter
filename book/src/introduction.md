# Arbiter

A PostgreSQL job queue for Haskell. Jobs commit with your transactions:

```haskell
-- Enqueue with your own writes
PG.withTransaction conn $ do
  _ <- PG.execute conn insertQuery row
  ArbS.inTransaction @AppRegistry conn "arbiter" $
    Arb.insertJob (Arb.defaultJob payload)

-- Ack with your own writes
config <- Worker.manualWorkerConfig 5 $ \job cbs ->
  Arb.withDbTransaction $ do
    saveResult (Arb.payload job)
    Worker.ack cbs job
```

- At-least-once delivery with leases, per-group ordering, a [dead-letter queue](features/dead-letter-queue.md) and [archiving](features/archiving.md)
- [Priority](features/priority.md), [deduplication](features/deduplication.md), [cron](features/cron.md) and [job trees](features/job-trees.md) with result fan-in
- Cross-queue [rate limits](features/rate-limiting.md) and [concurrency limits](features/concurrency-limiting.md)
- [Worker pools](worker/configuration.md) woken by [`LISTEN/NOTIFY`](worker/wakeups.md), with [liveness probes](worker/liveness.md)
- [OpenTelemetry](opentelemetry.md), [hooks](worker/hooks.md) and a [REST API with an admin UI](rest-api.md)
