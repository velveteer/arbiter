# Logging

A pool writes structured JSON logs. `logConfig` sets the destination and level.
`defaultLogConfig` writes `Info` and above to stdout. `silentLogConfig` writes
nothing.

| Destination | |
| --- | --- |
| stdout, stderr | |
| fast-logger `LoggerSet` | |
| callback | receives the level, message, and context as `[Pair]` |
| `LogTee` | writes to two destinations in order |
| `LogDiscard` | drops every message |

Handler and pool logs carry the job context. `additionalContext` adds pairs to
every message.

`LogConfig` and destinations: [`Arbiter.Worker.Logger` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Logger.html).
