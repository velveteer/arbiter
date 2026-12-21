# Cron Jobs

A payload type declares its queue's schedules with a `HasCron` instance. Each schedule has a name, an expression and the job it inserts on each tick.

```haskell
instance Arb.HasCron ReportPayload where
  cronSchedules =
    [ Arb.schedule "health-check" "*/5 * * * *" (\_kind tick -> Arb.defaultJob (RunHealthCheck tick))
    , Arb.schedule "nightly-report" "0 3 * * *" nightlyReport
        & Arb.setOverlap Arb.AllowOverlap
        -- catch up on the last day of missed ticks after downtime
        & Arb.setBackfill Time.nominalDay
      -- 09:30 New York time, Mon-Fri
    , Arb.schedule "market-open" "30 9 * * 1-5" (\_kind tick -> Arb.defaultJob (OpeningBell tick))
        & Arb.setTimezone "America/New_York"
    , Arb.schedule "weekly-audit" "0 6 * * 1" (\_kind tick -> Arb.defaultJob (Audit tick))
        & Arb.startDisabled
    ]
    where
      nightlyReport kind tick =
        Arb.defaultJob (GenerateReport tick)
          & Arb.setPriority (if kind == Worker.Replay then 10 else 0)
```

A schedule starts in UTC, skips a tick while the last job is pending or running, and replays no missed tick.

Migrations write a row for each schedule. A worker for the queue runs the schedules. It needs no cron configuration. A schedule fires once a migration has written its row, so run migrations before deploying a new one.

- An invalid expression is a type error.
- A schedule name is unique in the schema. A repeated name fails the migration.
- The pool checks each time zone at start.
- DST: a skipped local time does not run. A repeated one runs once, or twice with `*` in the minute or hour.
- The [REST API and admin UI](../rest-api.md) override a schedule at run time.

Write the instance in the payload type's module. A migration that cannot see the instance finds no schedules.

## Removing a Schedule

Delete it from the instance. Its row stays, with its overrides, and no worker fires it. To delete the rows of removed schedules, set `pruneCron` in the migration config:

```haskell
Mig.runMigrationsForRegistry (Proxy @AppRegistry) connStr "arbiter" Mig.defaultMigrationConfig {Mig.pruneCron = True}
```

Schedule functions: [`Arbiter.Core.Cron` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-Cron.html).
