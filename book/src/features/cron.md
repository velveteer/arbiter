# Cron Jobs

```haskell
import Arbiter.Worker.Cron qualified as Cron

let Right healthCheck = Cron.cronJob
      "health-check"        -- unique name
      "*/5 * * * *"         -- every 5 minutes (UTC)
      Cron.SkipOverlap      -- skip tick if previous job is still pending/running
      (\_kind tick -> Arb.defaultJob (RunHealthCheck tick))

    -- with backfill: catch up on missed ticks after downtime or scheduler delays
    Right nightlyReport = Cron.cronJob
      "nightly-report"
      "0 3 * * *"           -- 03:00 UTC daily
      Cron.AllowOverlap $ \kind tick -> -- each tick produces its own job
        let jobPriority = case kind of
              Cron.Replay -> 10
              Cron.Live -> 0
         in Arb.defaultJob (GenerateReport tick) & Arb.setPriority jobPriority
    nightlyWithBackfill = nightlyReport {Cron.backfill = Cron.Backfill 86400}

    -- in a specific timezone (validated at construction)
    Right marketOpen = Cron.cronJobInTimezone
      "market-open"
      "America/New_York"    -- IANA tz name
      "30 9 * * 1-5"        -- 09:30 local, Mon-Fri (DST-aware)
      Cron.SkipOverlap
      (\_kind tick -> Arb.defaultJob (OpeningBell tick))

config <- Worker.transactionalWorkerConfig 4 processScheduled
let configWithCron =
      config {Worker.cronJobs = [healthCheck, nightlyWithBackfill, marketOpen]}
```

| Policy | Behavior |
|--------|----------|
| `SkipOverlap` | At most one pending or running job per schedule. |
| `AllowOverlap` | One job per tick. Ticks can overlap. |

The builder gets `Live` or `Replay` (a backfilled tick) and the tick time.
A tick enqueues on the pool's queue, subject to the overlap policy.

| Setting | Behavior |
| --- | --- |
| `cronJobInTimezone` | DST-aware. `30 2 * * *` skips the spring day with no 02:30. `30 1 * * *` runs once on the fall day with two. `*/5 * * * *` runs through both 01:00 hours. |
| `Backfill n` | Replays ticks missed in the last `n` seconds. `SkipOverlap` replays only the earliest. |
| Failed insert | Logged. Skipped once a later tick fires. A `Backfill` schedule retries its newest failed tick. |

The REST API and admin UI override expression, overlap and time zone. `null`
restores the value from code. They also set the enabled state, which stays as
set until changed again.

## Removing a Schedule

Removing it from `cronJobs` stops it firing but keeps its row and overrides.
Retire it to delete the row on the next pool start:

```haskell
config {Worker.cronJobs = [healthCheck], Worker.retiredCronJobs = ["nightly-report"]}
```

Jobs it already enqueued still run.

Schedule type: [`Arbiter.Worker.Cron` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Cron.html).
