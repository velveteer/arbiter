LOCK TABLE "arbiter"."golden_jobs" IN SHARE ROW EXCLUSIVE MODE;
ALTER TABLE "arbiter"."golden_jobs_groups" ADD COLUMN IF NOT EXISTS ready_priority INT;
ALTER TABLE "arbiter"."golden_jobs_groups" ADD COLUMN IF NOT EXISTS ready_id BIGINT;
