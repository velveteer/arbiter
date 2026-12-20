ALTER TABLE "arbiter"."golden_jobs" ADD COLUMN IF NOT EXISTS backoff JSONB;
ALTER TABLE "arbiter"."golden_jobs_dlq" ADD COLUMN IF NOT EXISTS backoff JSONB;
ALTER TABLE "arbiter"."golden_jobs_archive" ADD COLUMN IF NOT EXISTS backoff JSONB;
