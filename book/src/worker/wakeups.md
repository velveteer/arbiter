# Wakeups (LISTEN/NOTIFY)

```haskell
import Pqi.Ffi qualified as Ffi

-- Keep the listener off the pool. By default it borrows one pool connection.
env <- ArbS.useDedicatedListener connStr =<< ArbS.createSimpleEnv AppRegistry connStr

let connect = ArbH.toHasqlConnect Ffi.adapter connStr
env <- ArbH.useDedicatedListener connect =<< ArbH.createHasqlEnv AppRegistry connect

-- Allow a slow server 30 seconds for each reply while the listener connects. The default is 10.
let config = Arb.defaultListenConfig {Arb.listenReplyTimeout = Just 30}
env <- ArbS.useDedicatedListenerWithConfig config connStr =<< ArbS.createSimpleEnv AppRegistry connStr

-- Poll only, for example behind a pooler without LISTEN support
env <- ArbS.disableListener <$> ArbS.createSimpleEnv AppRegistry connStr
```

The listener wakes workers at once for new jobs, pauses, force-cancels and cron
run-nows. Without one they land on the next poll, heartbeat or cron minute.

A dedicated listener does not read `connect_timeout` from the connection string. Use
`listenReplyTimeout`. It limits each step, from the TCP connection on. With `pqi-native` it
limits the full connect.
`arbiter-hasql` has the same function. For Orville, use `LibPQ.newLibPQListenerWithConfig`.

A claim can come back empty while jobs are ready, because another transaction has them
locked or a limit is full. No NOTIFY comes when that changes, so the worker polls again after
50 ms and doubles the wait up to `pollInterval`.

Orville runs poll-only unless its `OrvilleEnv` has a listener. See
[arbiter-orville](../backends/orville.md).
