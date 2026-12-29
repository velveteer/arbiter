# Backend Integration

Pick the adapter for your database library. Arbiter joins its connections and transactions.

| Library | Adapter | Worker bracket | SQL in a handler |
| --- | --- | --- | --- |
| postgresql-simple | [arbiter-simple](simple.md) | `ArbS.withSimpleDb` | `ArbS.withConn` gives a `Connection` |
| hasql | [arbiter-hasql](hasql.md) | `ArbH.withHasqlDb` | `ArbH.withConn` gives a `Hasql.Connection` |
| orville-postgresql | [arbiter-orville](orville.md) | `withOrvilleDb` | Orville calls in your monad |
| anything else | [your own](custom.md) | | |
