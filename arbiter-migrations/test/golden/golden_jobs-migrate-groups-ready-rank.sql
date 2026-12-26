LOCK TABLE "arbiter"."golden_jobs" IN SHARE ROW EXCLUSIVE MODE;
UPDATE "arbiter"."golden_jobs_groups" summary SET ready_priority = ranked.head[2], ready_id = ranked.head[3]
FROM (
  SELECT group_key, MIN(ARRAY[-attempts::bigint, priority::bigint, id]) AS head
  FROM "arbiter"."golden_jobs"
  WHERE group_key IS NOT NULL AND not_visible_until IS NULL AND NOT suspended AND cancel_requested_at IS NULL AND attempts < COALESCE(max_attempts, 10)
  GROUP BY group_key
) ranked WHERE summary.group_key = ranked.group_key;
DROP INDEX IF EXISTS "arbiter"."idx_golden_jobs_groups_ranking";
CREATE INDEX IF NOT EXISTS "idx_golden_jobs_groups_ranking"
ON "arbiter"."golden_jobs_groups" (ready_priority ASC, ready_id ASC)
WHERE ready_count > 0 AND in_flight_until IS NULL;

ALTER TABLE "arbiter"."golden_jobs_groups" DROP COLUMN IF EXISTS min_id;
