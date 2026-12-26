DROP INDEX IF EXISTS "arbiter"."idx_golden_jobs_ungrouped_due";
CREATE INDEX IF NOT EXISTS "idx_golden_jobs_ungrouped_due_ranking"
ON "arbiter"."golden_jobs" (priority ASC, not_visible_until ASC)
WHERE group_key IS NULL AND not_visible_until IS NOT NULL AND NOT suspended;

