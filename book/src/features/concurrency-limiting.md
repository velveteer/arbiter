# Concurrency Limiting

```haskell
import Arbiter.Concurrency
import Arbiter.Core (QueuePayload (..))

-- At most 2 syncs per store at once, across every queue in the registry
syncPolicy :: ConcurrencyPolicy
syncPolicy = concurrencyPolicy "store-sync" 2

data SyncPayload = SyncPayload {storeId :: Text}
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically SyncPayload)

instance QueuePayload SyncPayload where
  concurrencyFor = concurrencyBy syncPolicy storeId
  -- or globalConcurrency, chooseWhen, concurrencyByCase

-- The vendor reports new capacity. In a transactional handler this commits with the ack.
void $ setConcurrencyLimit syncPolicy {cpLimit = seats}
void $ clearConcurrencyLimit syncPolicy  -- back to the declared limit
```

- Run migrations before you deploy a new or changed policy. A policy with no row does not limit its jobs.
- A job stores its key when it is written. A new `concurrencyFor` does not change jobs already in the queue.
- After a PostgreSQL crash, a key that several queues share can pass its limit until the next
  [maintenance](../worker/maintenance.md) pass, 5 minutes by default.

## A Limit from IO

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
  cronSchedules = [Arb.schedule "refresh-vendor-seats" "*/5 * * * *" (\_ -> Arb.defaultJob RefreshSeats)]

refreshSeats :: Arb.JobRead VendorJob -> ArbS.SimpleDb AppRegistry IO ()
refreshSeats _job = do
  seats <- liftIO fetchVendorSeats
  void $ setConcurrencyLimit exportPolicy {cpLimit = seats}
```

> [!IMPORTANT]
> A job holds its slot from its claim until its ack, retry, release or suspend. A job
> whose lease expired keeps its slot until a worker claims it again, or claims
> another job of its group.
