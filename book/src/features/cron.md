# Cron Jobs

Declare schedules on a queue in the registry. The registry gives each schedule a name, an expression and an overlap policy.

```haskell
type AppRegistry =
  '[ Arb.Queue "reports" ReportPayload
       `Arb.WithCron`
         '[ Arb.Schedule "health-check" "*/5 * * * *" Arb.SkipOverlap
            -- catch up on the last day of missed ticks after downtime
          , Arb.Schedule "nightly-report" "0 3 * * *" Arb.AllowOverlap `Arb.BackfillSeconds` 86400
            -- 09:30 New York time, Mon-Fri
          , Arb.Schedule "market-open" "30 9 * * 1-5" Arb.SkipOverlap `Arb.InTimezone` "America/New_York"
          , Arb.StartDisabled (Arb.Schedule "weekly-audit" "0 6 * * 1" Arb.SkipOverlap)
          ]
   ]
```

Each schedule needs a `CronBuilder` instance. It makes the job for a tick.

```haskell
import Arbiter.Worker qualified as Worker

instance Worker.CronBuilder ReportPayload "health-check" where
  buildCron _kind tick = Arb.defaultJob (RunHealthCheck tick)

instance Worker.CronBuilder ReportPayload "nightly-report" where
  buildCron kind tick =
    Arb.defaultJob (GenerateReport tick)
      & Arb.setPriority (if kind == Worker.Replay then 10 else 0)
```

A worker for the queue runs its schedules. It needs no cron configuration. A schedule
fires once a migration has written its row, so run migrations before deploying a new one.

- A schedule name is unique in the registry. A repeated name is a type error.
- A schedule with no `CronBuilder` instance is a type error.
- The pool checks each expression and time zone at start.
- DST: a skipped local time does not run. A repeated one runs once, or twice with `*` in the minute or hour.
- The [REST API and admin UI](../rest-api.md) override a schedule at run time.

## One Instance for Many Schedules

A builder can be polymorphic in the schedule name. Read the name with `symbolVal`.

```haskell
instance KnownSymbol name => Worker.CronBuilder ReportPayload name where
  buildCron _kind tick = Arb.defaultJob (RunTask (Text.pack (symbolVal (Proxy @name))) tick)
```

## Removing a Schedule

Delete it from the registry. The next migration deletes its row.

Schedule types: [`Arbiter.Core.QueueRegistry` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-QueueRegistry.html).
