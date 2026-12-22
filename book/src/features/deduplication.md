# Deduplication

```haskell
-- a webhook delivered again while the charge is queued or running adds no second job
charge = Arb.defaultJob (ChargeOrder orderId)
  & Arb.setDedupKey (Just $ Arb.IgnoreDuplicate ("charge-" <> orderIdText))

-- a settings change replaces the pending sync with the newest payload
sync = Arb.defaultJob (SyncSettings accountId newSettings)
  & Arb.setDedupKey (Just $ Arb.ReplaceDuplicate ("sync-" <> accountIdText))

-- Nothing when skipped, or when the queued job can't be replaced (in flight, flagged for cancel, under another parent, has children, or is a suspended finalizer)
mJob <- Arb.insertJob sync
```

- Keys are scoped to one queue.
- A job releases its key when it completes or moves to the DLQ. A later insert
  with the same key runs again, so make a handler that must run once idempotent.
