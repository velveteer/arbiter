# Wakeups (LISTEN/NOTIFY)

```haskell
-- Default: the listener borrows one pool connection once a worker pool starts
env <- ArbS.createSimpleEnv (Proxy @AppRegistry) connStr "arbiter"

-- Keep the listener off the pool
env <- ArbS.useDedicatedListener connStr =<< ArbS.createSimpleEnv (Proxy @AppRegistry) connStr "arbiter"

let connect = ArbH.toHasqlConnect Ffi.adapter connStr
env <- ArbH.useDedicatedListener connect =<< ArbH.createHasqlEnv (Proxy @AppRegistry) connect "arbiter"

-- Poll only, for example behind a pooler without LISTEN support
env <- ArbS.disableListener <$> ArbS.createSimpleEnv (Proxy @AppRegistry) connStr "arbiter"
```

The listener wakes workers at once for new jobs, pauses, force-cancels and cron
run-nows. Without one they land on the next poll, heartbeat or cron minute.

Orville runs poll-only unless its `OrvilleEnv` has a listener. See
[arbiter-orville](../backends/orville.md).
