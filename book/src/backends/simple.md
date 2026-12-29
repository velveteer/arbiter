# arbiter-simple (postgresql-simple)

```haskell
ArbS.withSimpleDb AppRegistry connStr Arb.defaultPoolConfig $ \runDb ->
  runDb $ void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

-- An env your app keeps for its lifetime
env <- ArbS.createSimpleEnv AppRegistry connStr
ArbS.runSimpleDb env $
  void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

-- Workers, over a pool sized for them
Worker.runWorkerPoolsIn (ArbS.withSimpleDb AppRegistry connStr) workers

-- Enqueue in the same transaction as your own writes
PG.withTransaction conn $ do
  _ <- PG.execute conn "INSERT INTO orders (id) VALUES (?)" (PG.Only orderId)
  ArbS.inTransaction AppRegistry conn $
    void $ Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))

-- Your own SQL inside Worker.Commit or a transactional handler
ArbS.withConn $ \conn ->
  liftIO $ PG.execute conn "INSERT INTO orders (id) VALUES (?)" (PG.Only orderId)
```

Nested `Arb.withDbTransaction` calls are savepoints.

> Do not call `PG.withTransaction` on the `withConn` connection inside a transaction. It
> commits the outer transaction early. The writes then stay when the job fails, and a job
> that succeeds is reported as unavailable. Use `Arb.withDbTransaction` or
> `PG.withSavepoint`.

Other constructors: [arbiter-simple Haddocks](https://arbiterq.dev/arbiter-simple/Arbiter-Simple.html).
