# Cron Jobs

```haskell
{-# LANGUAGE OverloadedRecordDot #-}

import Data.Time.Zones.All (TZLabel (..))  -- from the tz package

data ReportPayload
  = RunHealthCheck UTCTime
  | GenerateReport UTCTime
  | OpeningBell UTCTime
  | Audit UTCTime
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically ReportPayload)

instance Arb.QueuePayload ReportPayload where
  cronSchedules =
    [ Arb.schedule "health-check" "*/5 * * * *" (\tick -> Arb.defaultJob (RunHealthCheck tick.time))
    , Arb.schedule "nightly-report" "0 3 * * *" nightlyReport
        & Arb.setOverlap Arb.AllowOverlap
        -- catch up on the last day of missed ticks after downtime
        & Arb.setBackfill Time.nominalDay
      -- 09:30 New York time, Mon-Fri
    , Arb.schedule "market-open" "30 9 * * 1-5" (\tick -> Arb.defaultJob (OpeningBell tick.time))
        & Arb.setTimezone America__New_York
    , Arb.schedule "weekly-audit" "0 6 * * 1" (\tick -> Arb.defaultJob (Audit tick.time))
        & Arb.startDisabled
    ]
    where
      nightlyReport tick =
        Arb.defaultJob (GenerateReport tick.time)
          & Arb.setPriority (if tick.kind == Arb.Replayed then 10 else 0)
```

| Setting | Default |
| --- | --- |
| Time zone | UTC |
| Overlap | skip a tick while the last job is pending or running |
| Backfill | none, a missed tick or a failed insert is not retried |

- Run migrations before you deploy a new schedule. They write the row that a worker fires.
- An invalid expression or time zone is a type error.
- A name is unique in the schema. A repeated name fails the migration.
- Only `AllowOverlap` keeps a [dedup key](deduplication.md) that the builder sets.
- The [REST API and admin UI](../rest-api.md) override a schedule at run time.

## Daylight Saving Time

| `America__New_York` | Clock skips 02:30 | Clock repeats 01:30 |
| --- | --- | --- |
| `"30 2 * * *"` | does not run that day | runs once |
| `"30 1 * * *"` | runs once | runs once |
| `"30 * * * *"` | runs in each hour that exists | runs in both 01:30s |

## A Worker That Fires No Schedules

```haskell
-- A canary or a local worker. It still runs the jobs. Keep one worker for the queue with it on.
config {Worker.cronEnabled = False}
```

## A Schedule from an Env Var

```haskell
import Arbiter.Core.Admin qualified as Admin

-- At startup, after migrations. A bad expression returns Left.
Worker.updateCronScheduleChecked "nightly-report"
  Admin.unchangedCronSchedule {Admin.patchExpression = Just (Just expression)}
```

## Run a Schedule Now

```haskell
-- RunReqStamped. A disabled schedule returns RunReqDisabled.
outcome <- Admin.requestCronRun "nightly-report"
```

## Removing a Schedule

Delete it from the instance. No worker fires it then.

```haskell
-- Also delete the rows of removed schedules, with their overrides
Mig.runMigrationsForRegistry AppRegistry connStr Mig.defaultMigrationConfig {Mig.pruneCron = True}
```

Schedule functions: [`Arbiter.Core.Cron` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Cron.html).
