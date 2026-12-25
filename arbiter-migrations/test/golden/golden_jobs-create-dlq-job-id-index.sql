CREATE INDEX IF NOT EXISTS "idx_golden_jobs_dlq_job_id"
ON "arbiter"."golden_jobs_dlq" (job_id);
