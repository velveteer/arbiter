# Concurrency Limiting

```haskell
import Arbiter.Concurrency

-- At most 2 syncs per tenant at once, across every queue in the registry
syncPolicy :: ConcurrencyPolicy
syncPolicy = concurrencyPolicy "tenant-sync" 2

instance HasConcurrency SyncPayload where
  concurrencyFor = concurrencyBy syncPolicy tenantOf
  -- or noConcurrency, globalConcurrency, chooseWhen, concurrencyByCase

-- The vendor reports new capacity. In a transactional handler this commits with the ack.
void $ setConcurrencyLimit syncPolicy {cpLimit = seats}
void $ clearConcurrencyLimit syncPolicy  -- back to the declared limit
```

> [!IMPORTANT]
> A job holds its slot from claim until ack, retry, nack or reclaim. A lease
> expiry does not release it.

## Limit 1 or a Group Key?

A backing-off job holds its group. Under a limit of 1 it frees the slot.
