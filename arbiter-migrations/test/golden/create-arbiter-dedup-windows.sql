CREATE TABLE IF NOT EXISTS "arbiter".arbiter_dedup_windows (
  queue_name TEXT NOT NULL,
  dedup_key TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (queue_name, dedup_key)
);
CREATE INDEX IF NOT EXISTS idx_arbiter_dedup_windows_expires_at ON "arbiter".arbiter_dedup_windows (expires_at);
