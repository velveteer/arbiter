# Logging

```haskell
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

-- Both stdout and the app logger
Worker.LogTee Worker.LogStdout (Worker.LogCallback appCallback)
```

Each pool's lines carry `worker_id`, and `pool` under `runWorkerPools` or
`runWorkerPoolsIn`, even with a replaced `logConfig`.
