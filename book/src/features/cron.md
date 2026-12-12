# Cron Jobs

```haskell
import Arbiter.Worker.Cron qualified as Cron

-- health check every 5 minutes (UTC). Skip a tick while the last one is pending or running.
let Right healthCheck = Cron.cronJob "health-check" "*/5 * * * *" Cron.SkipOverlap
      (\_kind tick -> Arb.defaultJob (RunHealthCheck tick))

    -- nightly report that catches up on the last day of missed ticks after downtime
    Right nightly = Cron.cronJob "nightly-report" "0 3 * * *" Cron.AllowOverlap $ \kind tick ->
      Arb.defaultJob (GenerateReport tick)
        & Arb.setPriority (if kind == Cron.Replay then 10 else 0)
    nightlyWithBackfill = nightly {Cron.backfill = Cron.Backfill 86400}

    -- market open at 09:30 New York time, Mon-Fri
    Right marketOpen = Cron.cronJobInTimezone "market-open" "America/New_York" "30 9 * * 1-5"
      Cron.SkipOverlap (\_kind tick -> Arb.defaultJob (OpeningBell tick))

config <- Worker.transactionalWorkerConfig 4 processScheduled
let configWithCron = config {Worker.cronJobs = [healthCheck, nightlyWithBackfill, marketOpen]}
```

- DST: a skipped local time does not run. A repeated one runs once, or twice with `*` in the minute or hour.
- The [REST API and admin UI](../rest-api.md) override a schedule at run time.

## Removing a Schedule

```haskell
-- Dropping a schedule from cronJobs stops it but keeps its row. Retire it to delete the row.
config {Worker.cronJobs = [healthCheck], Worker.retiredCronJobs = ["nightly-report"]}
```

Schedule type: [`Arbiter.Worker.Cron` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Cron.html).
