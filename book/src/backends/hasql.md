# arbiter-hasql (hasql)

```haskell
import Data.Pool (defaultPoolConfig, newPool)
import Pqi.Ffi qualified as Ffi -- pqi-ffi wraps libpq. pqi-native is pure Haskell.

let connect = ArbH.toHasqlConnect Ffi.adapter connStr
ArbH.withHasqlDb (Proxy @AppRegistry) connect "arbiter" Arb.defaultPoolConfig $ \runDb ->
  runDb $ void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

-- An env your app keeps for its lifetime
env <- ArbH.createHasqlEnv (Proxy @AppRegistry) connect "arbiter"
ArbH.runHasqlDb env $
  void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

-- Workers, over a pool sized for them
Worker.runWorkerPoolsIn (ArbH.withHasqlDb (Proxy @AppRegistry) connect "arbiter") workers

-- Enqueue in the same transaction as your own hasql work
_ <- Hasql.use conn (Session.script "BEGIN")
_ <- ArbH.inTransaction @AppRegistry conn "arbiter" $
  Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))
_ <- Hasql.use conn (Session.script "COMMIT")

-- Your own pool. The listener holds one of its slots.
let acquire = Hasql.acquire Ffi.adapter (ArbH.hasqlSettings connStr) >>= either (fail . show) pure
pool <- newPool (defaultPoolConfig acquire Hasql.release 60 10)
env <- ArbH.createHasqlEnvWithPool (Proxy @AppRegistry) pool "arbiter"

-- Behind PgBouncer in transaction mode: prepared statements off, LISTEN on a direct connection
let viaBouncer = ArbH.withoutPreparedStatements (ArbH.toHasqlConnect Ffi.adapter bouncerConnStr)
    direct = ArbH.toHasqlConnect Ffi.adapter directConnStr
poolCfg <- Worker.poolConfigForWorkers workers
env <- ArbH.useDedicatedListener direct =<< ArbH.createHasqlEnvWithConfig (Proxy @AppRegistry) viaBouncer "arbiter" poolCfg
ArbH.runHasqlDb env (Worker.runWorkerPools workers)

-- Prepared statements off for an env over your own pool, and for a pinned connection
let env' = ArbH.setPreparedStatements False env
ArbH.inTransactionWith @AppRegistry (ArbH.setPreparedStatements False) conn "arbiter" action
```

Other constructors:
[arbiter-hasql Haddocks](https://arbiterq.dev/arbiter-hasql/Arbiter-Hasql.html).
