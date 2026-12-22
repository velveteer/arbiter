# arbiter-simple (postgresql-simple)

```haskell
ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter" Arb.defaultPoolConfig $ \runDb ->
  runDb $ void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

-- An env your app keeps for its lifetime
env <- ArbS.createSimpleEnv (Proxy @AppRegistry) connStr "arbiter"
ArbS.runSimpleDb env $
  void $ Arb.insertJob (Arb.defaultJob $ SendWelcome "alice@example.com" "Alice")

-- Workers, over a pool sized for them
Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers

-- Enqueue in the same transaction as your own writes
PG.withTransaction conn $ do
  _ <- PG.execute conn "INSERT INTO orders (id) VALUES (?)" (PG.Only orderId)
  ArbS.inTransaction @AppRegistry conn "arbiter" $
    void $ Arb.insertJob (Arb.defaultJob (ProcessOrder orderId))

-- Your own SQL inside Worker.Commit
ArbS.withConn $ \conn ->
  liftIO $ PG.execute conn "INSERT INTO orders (id) VALUES (?)" (PG.Only orderId)
```

Transactional handlers receive a `Connection`. Nested transactions are savepoints. Other
constructors: [arbiter-simple Haddocks](https://arbiterq.dev/arbiter-simple/Arbiter-Simple.html).
