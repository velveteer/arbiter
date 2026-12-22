# Cron Jobs

A payload type declares its queue's schedules with a `HasCron` instance. Each schedule has a name, an expression and the job it inserts on each tick.

```haskell
import Data.Time.Zones.All (TZLabel (..))  -- from the tz package

data ReportPayload
  = RunHealthCheck UTCTime
  | GenerateReport UTCTime
  | OpeningBell UTCTime
  | Audit UTCTime
  deriving (Arb.HasKind, Arb.HasRateLimit, Arb.HasConcurrency) via (Arb.Defaults ReportPayload)

instance Arb.HasCron ReportPayload where
  cronSchedules =
    [ Arb.schedule "health-check" "*/5 * * * *" (\_kind tick -> Arb.defaultJob (RunHealthCheck tick))
    , Arb.schedule "nightly-report" "0 3 * * *" nightlyReport
        & Arb.setOverlap Arb.AllowOverlap
        -- catch up on the last day of missed ticks after downtime
        & Arb.setBackfill Time.nominalDay
      -- 09:30 New York time, Mon-Fri
    , Arb.schedule "market-open" "30 9 * * 1-5" (\_kind tick -> Arb.defaultJob (OpeningBell tick))
        & Arb.setTimezone America__New_York
    , Arb.schedule "weekly-audit" "0 6 * * 1" (\_kind tick -> Arb.defaultJob (Audit tick))
        & Arb.startDisabled
    ]
    where
      nightlyReport kind tick =
        Arb.defaultJob (GenerateReport tick)
          & Arb.setPriority (if kind == Arb.Replayed then 10 else 0)
```

A schedule starts in UTC, skips a tick while the last job is pending or running, and replays no missed tick.

Migrations write a row for each schedule. A worker for the queue runs the schedules. It needs no cron configuration. A schedule fires once a migration has written its row, so run migrations before deploying a new one.

- An invalid expression or time zone is a type error.
- A schedule name is unique in the schema. A repeated name fails the migration.
- `SkipOverlap` replaces the [dedup key](deduplication.md) of the job with its own. `AllowOverlap` keeps a key that the builder sets.
- DST: a skipped local time does not run. A repeated one runs once, or twice with `*` in the minute or hour.
- The [REST API and admin UI](../rest-api.md) override a schedule at run time.

A payload with no schedules derives `HasCron` through `Defaults`.

## A Worker That Fires No Schedules

```haskell
-- A canary or a local worker. It still runs the jobs. Keep one worker for the queue with it on.
config {Worker.cronEnabled = False}
```

## A Schedule from an Env Var

Declare a default, then override it at startup, after migrations. A bad expression returns `Left`.

```haskell
import Arbiter.Core.Admin qualified as Admin

-- expression :: Text, read from the env var
Worker.updateCronScheduleChecked "nightly-report"
  Admin.unchangedCronSchedule {Admin.patchExpression = Just (Just expression)}
```

## Removing a Schedule

Delete it from the instance. Its row stays, with its overrides, and no worker fires it. To delete the rows of removed schedules, set `pruneCron` in the migration config:

```haskell
Mig.runMigrationsForRegistry (Proxy @AppRegistry) connStr "arbiter" Mig.defaultMigrationConfig {Mig.pruneCron = True}
```

Schedule functions: [`Arbiter.Core.Cron` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Cron.html).
