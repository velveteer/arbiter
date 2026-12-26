DROP INDEX IF EXISTS "arbiter"."idx_golden_jobs_groups_next_due";
CREATE INDEX IF NOT EXISTS "idx_golden_jobs_groups_due_ranking"
ON "arbiter"."golden_jobs_groups" (min_priority ASC, next_due ASC)
WHERE next_due IS NOT NULL;

