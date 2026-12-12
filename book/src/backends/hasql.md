# arbiter-hasql (hasql)

`hasql` 2 and `resource-pool`. Handlers receive a `Hasql.Connection` in the
worker transaction.

```haskell
import Pqi.Ffi qualified as Ffi

env <- ArbH.createHasqlEnv (Proxy @AppRegistry) (ArbH.toHasqlConnect Ffi.adapter connStr) "arbiter"
ArbH.runHasqlDb env $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")
```

`toHasqlConnect` takes the transport adapter and the connection string.
`pqi-ffi` wraps libpq. `pqi-native` is pure Haskell.

Run workers over a pool sized for them:

```haskell
let connect = ArbH.toHasqlConnect Ffi.adapter connStr
Worker.runWorkerPoolsIn (ArbH.withHasqlDb (Proxy @AppRegistry) connect "arbiter") workers
```

Share a transaction with external hasql work:

```haskell
_ <- Hasql.use conn (Session.script "BEGIN")
ArbH.inTransaction @AppRegistry conn "arbiter" $
  Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))
_ <- Hasql.use conn (Session.script "COMMIT")
```

Behind a pooler without prepared statements, such as PgBouncer in transaction
mode, turn them off in the connection settings:
`ArbH.withoutPreparedStatements (ArbH.toHasqlConnect Ffi.adapter connStr)`.
Every env made from those settings, including `withHasqlDb`, honors it. For a
custom pool use `ArbH.setPreparedStatements False env`, and for a pinned
connection `ArbH.inTransactionWith (ArbH.setPreparedStatements False)`.

With a custom pool, the environment reserves one connection for
`LISTEN/NOTIFY`. Any adapter can open the pool:

```haskell
import Data.Pool (defaultPoolConfig, newPool)
import Pqi.Ffi qualified as Ffi

let acquire = Hasql.acquire Ffi.adapter (ArbH.hasqlSettings connStr) >>= either (fail . show) pure
pool <- newPool (defaultPoolConfig acquire Hasql.release 60 10)
env <- ArbH.createHasqlEnvWithPool (Proxy @AppRegistry) pool "arbiter"
```

Environment and pool constructors: [arbiter-hasql Haddocks](https://arbiterq.dev/arbiter-hasql/Arbiter-Hasql.html).
