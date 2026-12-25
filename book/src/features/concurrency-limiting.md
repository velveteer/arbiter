# Concurrency Limiting

```haskell
import Arbiter.Concurrency

-- At most 2 syncs per tenant at once, across every queue in the registry
syncPolicy :: ConcurrencyPolicy
syncPolicy = concurrencyPolicy "tenant-sync" 2

data SyncPayload = SyncPayload {tenantOf :: Text}
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically SyncPayload)

instance QueuePayload SyncPayload where
  concurrencyFor = concurrencyBy syncPolicy tenantOf
  -- or globalConcurrency, chooseWhen, concurrencyByCase

-- The vendor reports new capacity. In a transactional handler this commits with the ack.
void $ setConcurrencyLimit syncPolicy {cpLimit = seats}
void $ clearConcurrencyLimit syncPolicy  -- back to the declared limit
```

- Run migrations before you deploy a new or changed policy. A policy with no row does not limit its jobs.
- A job stores its key when it is written. A new `concurrencyFor` does not change jobs already in the queue.

## A Limit from IO

The declared limit is the default. An override applies to every replica at the next claim.

```haskell
-- At most as many exports at once as the vendor has seats, across every replica
exportPolicy :: ConcurrencyPolicy
exportPolicy = concurrencyPolicy "vendor-export" 1  -- until the first refresh

data ExportPayload = ExportPayload {exportId :: Text}
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically ExportPayload)

instance QueuePayload ExportPayload where
  concurrencyFor = globalConcurrency exportPolicy "all"

-- Refresh the limit every 5 minutes
data VendorJob = RefreshSeats
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically VendorJob)

instance QueuePayload VendorJob where
  cronSchedules = [Arb.schedule "refresh-vendor-seats" "*/5 * * * *" (\_ _ -> Arb.defaultJob RefreshSeats)]

refreshSeats :: Arb.JobHandler (ArbS.SimpleDb AppRegistry IO) VendorJob ()
refreshSeats _conn _job = do
  seats <- liftIO fetchVendorSeats
  void $ setConcurrencyLimit exportPolicy {cpLimit = seats}
```

> [!IMPORTANT]
> A job holds its slot from claim until ack, retry, release, suspend or reclaim. A
> lease expiry does not release it. A later claim in the job's group does.
