# Writing a Backend

```haskell
-- An Orville app (with a MonadOrville AppM instance) making AppM its own backend
instance Arb.MonadArbiter AppM where
  type RegistryOf AppM = AppRegistry
  type Handler AppM job result = job -> AppM result
  getSchema = asks appSchema
  executeQuery = ArbO.orvilleExecuteQuery
  executeStatement = ArbO.orvilleExecuteStatement
  withDbTransaction = ArbO.orvilleWithDbTransaction -- READ COMMITTED, and nested calls must be savepoints
  runHandlerWithConnection = ArbO.orvilleRunHandlerWithConnection
  getListener = asks appListener -- Nothing polls
```

`Arbiter.Simple.MonadArbiter` and `Arbiter.Hasql.MonadArbiter` export the matching primitives. Override `executeQueryPrepared` to prepare hot-path queries (claims, acks) once per connection. Signatures: [`MonadArbiter` Haddocks](https://arbiterq.dev/arbiter-core/Arbiter-Core-MonadArbiter.html).
