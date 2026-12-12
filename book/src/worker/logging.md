# Logging

A pool writes structured JSON logs to stdout at `Info` and above. Pool and
hook logs carry the job context. Every line carries `worker_id`, and lines
from `runWorkerPools` and `runWorkerPoolsIn` also carry `pool`, the queue name.
A replaced `logConfig` keeps both, since the run adds them.

```haskell
import Arbiter.Worker qualified as Worker

-- Debug to stderr, tagged with the deploy
config
  { Worker.logConfig =
      Worker.defaultLogConfig
        { Worker.minLogLevel = Worker.Debug
        , Worker.logDestination = Worker.LogStderr
        , Worker.additionalContext = pure ["release" Worker..= gitSha]
        }
  }

-- Into the application's logger
config
  { Worker.logConfig =
      Worker.defaultLogConfig
        { Worker.logDestination = Worker.LogCallback $ \level msg ctx ->
            appLog (toAppLevel level) msg (Aeson.object ctx)
        }
  }

-- Nothing
config {Worker.logConfig = Worker.silentLogConfig}
```

| `LogDestination` | |
| --- | --- |
| `LogStdout`, `LogStderr` | JSON lines |
| `LogFastLogger` | a fast-logger `LoggerSet` |
| `LogCallback` | level, message, context as `[Pair]` |
| `LogTee a b` | both, `a` first |
| `LogDiscard` | nothing |

`LogConfig` and destinations: [`Arbiter.Worker.Logger` Haddocks](https://arbiterq.dev/arbiter-worker/Arbiter-Worker-Logger.html).
