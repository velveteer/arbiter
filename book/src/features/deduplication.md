# Deduplication

```haskell
-- a webhook delivered again while the charge is queued or running adds no second job
charge = Arb.defaultJob (ChargeOrder orderId)
  & Arb.setDedupKey (Just $ Arb.IgnoreDuplicate ("charge-" <> orderIdText))

-- a settings change replaces the pending sync with the newest payload
sync = Arb.defaultJob (SyncSettings accountId newSettings)
  & Arb.setDedupKey (Just $ Arb.ReplaceDuplicate ("sync-" <> accountIdText))

-- a webhook delivered again within a day adds no second job, even after the first completes
webhook = Arb.defaultJob (HandleWebhook event)
  & Arb.setDedupKey (Just $ Arb.IgnoreWithin (24 * 3600) ("webhook-" <> eventId))

Arb.insertJob sync >>= \case
  Arb.Inserted job -> ...
  Arb.Replaced job -> ...                          -- same id as the queued job
  Arb.Skipped (Arb.HeldByJob jobId) -> ...
  Arb.Skipped (Arb.HeldByWindow openUntil) -> ...  -- an open IgnoreWithin window
  Arb.Skipped Arb.HolderGone -> ...                -- the key is free again, insert again

mJob <- Arb.insertedJob <$> Arb.insertJob sync     -- Nothing when skipped
results <- Arb.insertJobsBatch [charge, sync]      -- one result per job, in order
```

- `ReplaceDuplicate` can't replace a job that is in flight, flagged for cancel,
  under another parent, has children, or is a suspended finalizer.
- Keys are scoped to one queue.
- A job releases its key when it completes or moves to the DLQ. A later insert
  with the same key runs again.
- An `IgnoreWithin` window starts at the insert and lasts from 1 second to 100 years. It holds the key until it ends,
  even when the job completes, fails or is cancelled. Only `IgnoreWithin` reads
  it, so use one strategy for a key.
- A job can run more than once after a crash, so a handler that must take effect
  once needs to be idempotent.
