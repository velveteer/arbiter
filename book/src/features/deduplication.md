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
```

| Key | Held until | A second insert |
| --- | --- | --- |
| `IgnoreDuplicate` | the job completes or moves to the DLQ | is skipped |
| `ReplaceDuplicate` | the job completes or moves to the DLQ | replaces the queued job |
| `IgnoreWithin` | the job is gone and the window has ended | is skipped |

## What the Insert Did

```haskell
Arb.insertJob sync >>= \case
  Arb.Inserted job -> ...
  Arb.Replaced job -> ...                          -- same id as the queued job
  Arb.Skipped (Arb.HeldByJob jobId) -> ...
  Arb.Skipped (Arb.HeldByWindow openUntil) -> ...  -- an open IgnoreWithin window
  Arb.Skipped Arb.HolderGone -> ...                -- the key is free again, insert again

mJob <- Arb.insertedJob <$> Arb.insertJob sync     -- Nothing when skipped
results <- Arb.insertJobsBatch [charge, sync]      -- one result per job, in order

-- The queued job that holds a key
holder <- Arb.getJobByDedupKey SyncPayload ("sync-" <> accountIdText)
```

## One Strategy per Key

```haskell
-- Only IgnoreWithin reads the window
Arb.insertJob (event & Arb.setDedupKey (Just (Arb.IgnoreWithin 3600 "evt-1")))  -- Inserted
-- ... the job completes ...
Arb.insertJob (event & Arb.setDedupKey (Just (Arb.IgnoreWithin 3600 "evt-1")))  -- Skipped
Arb.insertJob (event & Arb.setDedupKey (Just (Arb.IgnoreDuplicate "evt-1")))    -- Inserted
```

- `ReplaceDuplicate` skips when the queued job is in flight, flagged for cancel, under
  another parent, has children, or is a suspended finalizer.
- A `ReplaceDuplicate` batch or a job tree with dedup keys can deadlock with a concurrent
  transaction on the same jobs or groups. PostgreSQL aborts one of them with `40P01`.
- Keys are scoped to one queue.
- A job can run more than once after a crash. Make its handler idempotent.
