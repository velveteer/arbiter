# Wakeups (LISTEN/NOTIFY)

```haskell
import Pqi.Ffi qualified as Ffi

-- Keep the listener off the pool. By default it borrows one pool connection.
env <- ArbS.useDedicatedListener connStr =<< ArbS.createSimpleEnv AppRegistry connStr

let connect = ArbH.toHasqlConnect Ffi.adapter connStr
env <- ArbH.useDedicatedListener connect =<< ArbH.createHasqlEnv AppRegistry connect

-- Allow a slow server 30 seconds for each reply while the listener connects. The default is
-- 10. connect_timeout in the connection string does not apply.
let config = Arb.defaultListenConfig {Arb.listenReplyTimeout = Just 30}
env <- ArbS.useDedicatedListenerWithConfig config connStr =<< ArbS.createSimpleEnv AppRegistry connStr
env <- ArbH.useDedicatedListenerWithConfig config connect =<< ArbH.createHasqlEnv AppRegistry connect

-- Orville polls unless its env has a listener
listener <- LibPQ.newLibPQListener connStr
let workerEnv = ArbO.withListener listener arbiterEnv

-- Poll only, for example behind a pooler without LISTEN support
env <- ArbS.disableListener <$> ArbS.createSimpleEnv AppRegistry connStr
let polling = emailConfig {Worker.pollInterval = 1}  -- the longest wait between polls, 5 by default
```

| Event | With a listener | Without |
| --- | --- | --- |
| new job | at once | next poll |
| pause, force-cancel | at once | next heartbeat |
| cron run-now | at once | next cron minute |

- The wakeup triggers come from `enableNotifications` in the [migration
  config](../quick-start.md#migrations), on by default. With it off, new jobs wait for the
  next poll.
- When ready jobs are locked or over a limit, the worker polls again after 50 ms and doubles
  the wait up to `pollInterval`.
- With `pqi-native`, `listenReplyTimeout` limits the full connect.
