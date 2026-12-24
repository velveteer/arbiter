DROP TRIGGER IF EXISTS "maintain_golden_jobs_concurrency_insert" ON "arbiter"."golden_jobs";
DROP TRIGGER IF EXISTS "maintain_golden_jobs_concurrency_delete" ON "arbiter"."golden_jobs";
DROP TRIGGER IF EXISTS "maintain_golden_jobs_concurrency_update" ON "arbiter"."golden_jobs";

DROP TRIGGER IF EXISTS "maintain_golden_jobs_in_flight_insert" ON "arbiter"."golden_jobs";
CREATE TRIGGER "maintain_golden_jobs_in_flight_insert"
AFTER INSERT ON "arbiter"."golden_jobs"
REFERENCING NEW TABLE AS new_table
FOR EACH STATEMENT EXECUTE FUNCTION "arbiter"."maintain_golden_jobs_concurrency_insert"();

DROP TRIGGER IF EXISTS "maintain_golden_jobs_in_flight_delete" ON "arbiter"."golden_jobs";
CREATE TRIGGER "maintain_golden_jobs_in_flight_delete"
AFTER DELETE ON "arbiter"."golden_jobs"
REFERENCING OLD TABLE AS old_table
FOR EACH STATEMENT EXECUTE FUNCTION "arbiter"."maintain_golden_jobs_concurrency_delete"();

DROP TRIGGER IF EXISTS "maintain_golden_jobs_in_flight_update" ON "arbiter"."golden_jobs";
CREATE TRIGGER "maintain_golden_jobs_in_flight_update"
AFTER UPDATE ON "arbiter"."golden_jobs"
REFERENCING OLD TABLE AS old_table NEW TABLE AS new_table
FOR EACH STATEMENT EXECUTE FUNCTION "arbiter"."maintain_golden_jobs_concurrency_update"();
