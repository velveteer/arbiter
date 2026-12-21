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

## A Limit from IO

The declared limit is the default the migration seeds. To take the limit from IO, such as a vendor's seat count, set an override. Every replica reads it at claim time. A cron job keeps it current:

```haskell
-- At most as many exports at once as the vendor has seats, across every replica
exportPolicy :: ConcurrencyPolicy
exportPolicy = concurrencyPolicy "vendor-export" 1  -- until the first refresh

data ExportPayload = ExportPayload {exportId :: Text}
  deriving (Arb.HasKind, Arb.HasRateLimit, Arb.HasCron) via (Arb.Defaults ExportPayload)

instance HasConcurrency ExportPayload where
  concurrencyFor = globalConcurrency exportPolicy "all"

-- Refresh the limit every 5 minutes
data VendorJob = RefreshSeats
  deriving (Arb.HasKind, Arb.HasRateLimit, Arb.HasConcurrency) via (Arb.Defaults VendorJob)

instance Arb.HasCron VendorJob where
  cronSchedules = [Arb.schedule "refresh-vendor-seats" "*/5 * * * *" (\_ _ -> Arb.defaultJob RefreshSeats)]

refreshSeats :: Arb.JobHandler (ArbS.SimpleDb AppRegistry IO) VendorJob ()
refreshSeats _conn _job = do
  seats <- liftIO fetchVendorSeats
  void $ setConcurrencyLimit exportPolicy {cpLimit = seats}
```

> [!IMPORTANT]
> A job holds its slot from claim until ack, retry, nack, suspend or reclaim. A
> lease expiry does not release it. A later claim in the job's group does.
