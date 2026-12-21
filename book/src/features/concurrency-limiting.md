# Concurrency Limiting

```haskell
import Arbiter.Concurrency

-- At most 2 syncs per tenant at once, across every queue in the registry
syncPolicy :: ConcurrencyPolicy
syncPolicy = concurrencyPolicy "tenant-sync" 2

data SyncPayload = SyncPayload {tenantOf :: Text}
  deriving (Arb.HasKind, Arb.HasRateLimit, Arb.HasCron) via (Arb.Defaults SyncPayload)

instance HasConcurrency SyncPayload where
  concurrencyFor = concurrencyBy syncPolicy tenantOf
  -- or globalConcurrency, chooseWhen, concurrencyByCase

-- A payload with no cap derives HasConcurrency through Arb.Defaults

-- The vendor reports new capacity. In a transactional handler this commits with the ack.
void $ setConcurrencyLimit syncPolicy {cpLimit = seats}
void $ clearConcurrencyLimit syncPolicy  -- back to the declared limit
```

> [!IMPORTANT]
> A job holds its slot from claim until ack, retry, nack, suspend or reclaim. A
> lease expiry does not release it. A later claim in the job's group does.
