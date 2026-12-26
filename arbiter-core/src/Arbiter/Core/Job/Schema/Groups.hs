{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE QuasiQuotes #-}
{-# OPTIONS_HADDOCK not-home #-}

-- | Internal to the arbiter packages. Not covered by the PVP.
--
-- Schema for the per-queue group summary table and the statement-level triggers
-- that maintain it. The summary carries each group's head, counts and visibility
-- deadlines. The claim ranks groups from it.
module Arbiter.Core.Job.Schema.Groups
  ( -- * Grouped Job Indexes
    createJobQueueGroupKeyIndexSQL
  , createJobQueueGroupRetriedIndexSQL
  , createJobQueueGroupedDueIndexSQL
  , createJobQueueGroupInFlightIndexSQL

    -- * Groups table SQL
  , createGroupsTableSQL
  , migrateGroupsReadyRankingSQL
  , migrateGroupsDueRankingSQL
  , addGroupsReadyRankColumnsSQL
  , migrateGroupsReadyRankSQL
  , createGroupsEmptiedIndexSQL

    -- * Summary column definitions
  , groupSummary
  , inFlightPredicate

    -- * Groups trigger SQL
  , createGroupsTriggerFunctionsSQL
  , groupsTriggerFunctionsVersion
  , createGroupsTriggersSQL
  , groupsTriggerBase
  ) where

import Data.Text (Text)
import Data.Text qualified as T
import NeatInterpolation (text)

import Arbiter.Core.Job.Schema
  ( SchemaName
  , TableName
  , createMaintenanceTriggersSQL
  , indexSQL
  , jobQueueGroupsTable
  , jobQueueTable
  , maintenanceFunctionNames
  , qualifiedName
  , queueIndexName
  , stampTriggerFunctionsSQL
  )
import Arbiter.Core.SqlLiterals (addColumnSQL, attemptsLeftSQL, dollarQuote, lockGroupKeyOnConflictSQL, quoteIdentifier)

-- | Partial index over @(group_key, priority, id)@, read by the claim's LATERAL
-- subqueries and by the maintenance triggers recomputing a group's minima.
createJobQueueGroupKeyIndexSQL :: SchemaName -> TableName -> Text
createJobQueueGroupKeyIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "group_key")
    (jobQueueTable schemaName tableName)
    "group_key, priority ASC, id ASC"
    (Just "group_key IS NOT NULL")

-- | Partial index over @(group_key, attempts DESC, priority, id)@ for retried rows,
-- read wherever a claim takes a group's rows in claim order. Retried rows rank ahead of
-- the rest. The claim merges this run with the @(group_key, priority, id)@ scan.
createJobQueueGroupRetriedIndexSQL :: SchemaName -> TableName -> Text
createJobQueueGroupRetriedIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "group_retried")
    (jobQueueTable schemaName tableName)
    "group_key, attempts DESC, priority ASC, id ASC"
    (Just "group_key IS NOT NULL AND attempts > 0")

-- | Parked grouped jobs (scheduled, backoff or leased) by visibility deadline. Group
-- maintenance uses this index to replace @next_due@ with one point lookup.
createJobQueueGroupedDueIndexSQL :: SchemaName -> TableName -> Text
createJobQueueGroupedDueIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "grouped_due")
    (jobQueueTable schemaName tableName)
    "group_key, not_visible_until ASC"
    (Just "group_key IS NOT NULL AND not_visible_until IS NOT NULL AND NOT suspended")

-- | Possible in-flight grouped jobs by descending lease deadline. The query
-- applies the time-dependent part of the predicate at runtime.
createJobQueueGroupInFlightIndexSQL :: SchemaName -> TableName -> Text
createJobQueueGroupInFlightIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "group_in_flight")
    (jobQueueTable schemaName tableName)
    "group_key, not_visible_until DESC NULLS LAST"
    ( Just
        "group_key IS NOT NULL AND not_visible_until IS NOT NULL AND NOT suspended AND (attempts > 0 OR throttled_until IS NOT NULL)"
    )

-- | Create a queue's groups table, one summary row per @group_key@ carrying the group's
-- precomputed minima, counts and @in_flight_until@. Maintained by the triggers
-- 'createGroupsTriggersSQL' installs.
createGroupsTableSQL :: SchemaName -> TableName -> Text
createGroupsTableSQL schemaName tableName =
  let groupsTbl = jobQueueGroupsTable schemaName tableName
   in T.unlines
        [ "CREATE TABLE IF NOT EXISTS " <> groupsTbl <> " ("
        , "  group_key TEXT PRIMARY KEY,"
        , "  min_priority INT NOT NULL DEFAULT 0,"
        , "  min_id BIGINT NOT NULL DEFAULT 0,"
        , "  job_count INT NOT NULL DEFAULT 0,"
        , "  in_flight_until TIMESTAMPTZ DEFAULT NULL"
        , ");"
        ]

-- | Add @ready_count@ and @next_due@ to the groups summary, make the ranking
-- index partial on ready rows, and add the @next_due@ due-finder.
migrateGroupsReadyRankingSQL :: SchemaName -> TableName -> Text
migrateGroupsReadyRankingSQL schemaName tableName =
  let groupsTbl = jobQueueGroupsTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      qidx = quoteIdentifier . queueIndexName tableName
   in T.unlines
        [ addColumnSQL groupsTbl "ready_count INT NOT NULL DEFAULT 0"
        , addColumnSQL groupsTbl "next_due TIMESTAMPTZ"
        , "UPDATE " <> groupsTbl <> " g SET"
        , "  min_priority = sub.mp, min_id = sub.mi, ready_count = COALESCE(sub.rc, 0), next_due = sub.nd"
        , "FROM ("
        , "  SELECT group_key,"
        , "    MIN(priority) AS mp,"
        , "    MIN(id) AS mi,"
        , "    COUNT(*) FILTER (WHERE not_visible_until IS NULL AND NOT suspended) AS rc,"
        , "    MIN(not_visible_until) FILTER (WHERE not_visible_until IS NOT NULL AND NOT suspended) AS nd"
        , "  FROM " <> tbl <> " WHERE group_key IS NOT NULL GROUP BY group_key"
        , ") sub WHERE g.group_key = sub.group_key;"
        , "DROP INDEX IF EXISTS " <> qualifiedName schemaName (queueIndexName tableName "groups_ranking") <> ";"
        , "CREATE INDEX IF NOT EXISTS "
            <> qidx "groups_ranking"
            <> " ON "
            <> groupsTbl
            <> " (min_priority ASC, min_id ASC) WHERE ready_count > 0 AND in_flight_until IS NULL;"
        , "CREATE INDEX IF NOT EXISTS "
            <> qidx "groups_next_due"
            <> " ON "
            <> groupsTbl
            <> " (next_due ASC) WHERE next_due IS NOT NULL;"
        ]

-- | Replace the @next_due@ due-finder with one that ranks by priority first.
migrateGroupsDueRankingSQL :: SchemaName -> TableName -> Text
migrateGroupsDueRankingSQL schemaName tableName =
  T.unlines
    [ "DROP INDEX IF EXISTS " <> qualifiedName schemaName (queueIndexName tableName "groups_next_due") <> ";"
    , indexSQL
        (queueIndexName tableName "groups_due_ranking")
        (jobQueueGroupsTable schemaName tableName)
        "min_priority ASC, next_due ASC"
        (Just "next_due IS NOT NULL")
    ]

-- | Add the rank of a group's next ready job to the summary. It is NULL in a group with none.
addGroupsReadyRankColumnsSQL :: SchemaName -> TableName -> Text
addGroupsReadyRankColumnsSQL schemaName tableName =
  T.unlines (lockOutWriters schemaName tableName : map (addColumnSQL groupsTbl) ["ready_priority INT", "ready_id BIGINT"])
  where
    groupsTbl = jobQueueGroupsTable schemaName tableName

-- | Wait for the writers of the job table and keep out new ones until the commit. A writer
-- locks the job table before the summary, so a change of the summary table must too.
lockOutWriters :: SchemaName -> TableName -> Text
lockOutWriters schemaName tableName =
  "LOCK TABLE " <> jobQueueTable schemaName tableName <> " IN SHARE ROW EXCLUSIVE MODE;"

-- | Fill the rank of each group's next ready job, make the ranking index use it, and drop
-- @min_id@. The trigger functions that maintain the rank must be in place.
migrateGroupsReadyRankSQL :: SchemaName -> TableName -> Text
migrateGroupsReadyRankSQL schemaName tableName =
  let groupsTbl = jobQueueGroupsTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      ready = readyPredicate ""
      claimOrder = claimOrderKey ""
      ranking = queueIndexName tableName "groups_ranking"
   in T.unlines
        [ lockOutWriters schemaName tableName
        , "UPDATE " <> groupsTbl <> " summary SET ready_priority = ranked.head[2], ready_id = ranked.head[3]"
        , "FROM ("
        , "  SELECT group_key, MIN(" <> claimOrder <> ") AS head"
        , "  FROM " <> tbl
        , "  WHERE group_key IS NOT NULL AND " <> ready
        , "  GROUP BY group_key"
        , ") ranked WHERE summary.group_key = ranked.group_key;"
        , "DROP INDEX IF EXISTS " <> qualifiedName schemaName ranking <> ";"
        , indexSQL
            ranking
            groupsTbl
            "ready_priority ASC, ready_id ASC"
            (Just "ready_count > 0 AND in_flight_until IS NULL")
        , "ALTER TABLE " <> groupsTbl <> " DROP COLUMN IF EXISTS min_id;"
        ]

-- | Index over the summary rows the maintenance triggers emptied in place.
createGroupsEmptiedIndexSQL :: SchemaName -> TableName -> Text
createGroupsEmptiedIndexSQL schemaName tableName =
  indexSQL
    (queueIndexName tableName "groups_emptied")
    (jobQueueGroupsTable schemaName tableName)
    "group_key"
    (Just "job_count = 0")

-- | The @ON CONFLICT@ merge of newly grouped rows into an existing group summary.
-- The ready rank is whichever side ranks first as a whole @(ready_priority, ready_id)@ pair.
-- New rows have no attempts, so they stay behind a retried job.
groupsMergeSet :: Text -> Text -> Text
groupsMergeSet groupsTbl tbl =
  let ready = readyPredicate "q."
      takesReady =
        [text|
          EXCLUDED.ready_count > 0 AND (${groupsTbl}.ready_count = 0
            OR (EXCLUDED.ready_priority, EXCLUDED.ready_id) < (${groupsTbl}.ready_priority, ${groupsTbl}.ready_id)
              AND NOT EXISTS (
                SELECT 1 FROM ${tbl} q
                WHERE q.group_key = ${groupsTbl}.group_key AND q.attempts > 0 AND ${ready}
              ))
        |]
      due =
        groupDue
          [text|${groupsTbl}.ready_count + EXCLUDED.ready_count|]
          [text|LEAST(${groupsTbl}.next_due, EXCLUDED.next_due)|]
          [text|CASE WHEN ${groupsTbl}.in_flight_until > NOW() THEN ${groupsTbl}.in_flight_until END|]
   in [text|
    min_priority = CASE WHEN ${groupsTbl}.job_count = 0 THEN EXCLUDED.min_priority
      ELSE LEAST(${groupsTbl}.min_priority, EXCLUDED.min_priority) END,
    ready_priority = CASE WHEN ${takesReady} THEN EXCLUDED.ready_priority
      ELSE ${groupsTbl}.ready_priority END,
    ready_id = CASE WHEN ${takesReady} THEN EXCLUDED.ready_id
      ELSE ${groupsTbl}.ready_id END,
    job_count = ${groupsTbl}.job_count + EXCLUDED.job_count,
    ready_count = ${groupsTbl}.ready_count + EXCLUDED.ready_count,
    next_due = ${due}
  |]

-- | Lock a queue's existing group summaries in @group_key@ order.
groupsLock :: Text -> Text -> Text
groupsLock groupsTbl keys =
  [text|
    PERFORM 1 FROM ${groupsTbl} g
    WHERE g.group_key IN (${keys})
    ORDER BY g.group_key FOR UPDATE;
  |]

-- | Create the missing group summaries and lock the existing ones, in one @group_key@
-- order pass. A row another transaction is creating is waited on in its turn.
groupsCreateLock :: Text -> Text -> Text
groupsCreateLock groupsTbl keys =
  [text|
    INSERT INTO ${groupsTbl} (group_key)
    SELECT DISTINCT group_key FROM (${keys}) created ORDER BY group_key
    ${lockGroupKeyOnConflictSQL};
  |]

groupsInsertFunction :: Text -> Text -> Text -> Text
groupsInsertFunction funcName groupsTbl tbl =
  let mergeSet = groupsMergeSet groupsTbl tbl
      aggs = groupAggregates ""
      lockRows = groupsCreateLock groupsTbl "SELECT group_key FROM new_table WHERE group_key IS NOT NULL"
   in [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM new_table WHERE group_key IS NOT NULL LIMIT 1) THEN
        RETURN NULL;
      END IF;

      ${lockRows}

      INSERT INTO ${groupsTbl} (group_key, min_priority, ready_priority, ready_id, job_count, ready_count, next_due)
      SELECT group_key,
        ${aggs}
      FROM new_table
      WHERE group_key IS NOT NULL
      GROUP BY group_key
      ORDER BY group_key
      ON CONFLICT (group_key) DO UPDATE SET
        ${mergeSet},
        in_flight_until = CASE WHEN ${groupsTbl}.in_flight_until <= NOW()
          THEN NULL ELSE ${groupsTbl}.in_flight_until END;

      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

-- | The group summary aggregates over newly grouped job rows. @col@ prefixes each
-- column.
groupAggregates :: Text -> Text
groupAggregates col =
  let ranked = rankAndCounts col
      due = scheduledDueAggregate col
   in [text|
    ${ranked},
    ${due} AS next_due
  |]

-- | The whole group summary over job rows grouped by @group_key@.
groupSummary :: Text
groupSummary =
  let ranked = rankAndCounts ""
      inFlight = inFlightPredicate ""
      leaseEnd = [text|MAX(not_visible_until) FILTER (WHERE ${inFlight})|]
      due = groupDue (readyCountAggregate "") (scheduledDueAggregate "") leaseEnd
   in [text|
    ${ranked},
    ${due} AS next_due,
    ${leaseEnd} AS in_flight_until
  |]

-- | The summary columns that rank a group and count its jobs. The claim ranks ready groups by
-- @ready_priority@ and @ready_id@, the ready job it takes first. It ranks due groups by
-- @min_priority@, which counts every job, because a job comes due with no write that could
-- change a rank.
rankAndCounts :: Text -> Text
rankAndCounts col =
  let readyCount = readyCountAggregate col
      ready = readyPredicate col
      claimOrder = claimOrderKey col
   in [text|
    MIN(${col}priority) AS min_priority,
    (MIN(${claimOrder}) FILTER (WHERE ${ready}))[2]::int AS ready_priority,
    (MIN(${claimOrder}) FILTER (WHERE ${ready}))[3] AS ready_id,
    COUNT(*) AS job_count,
    ${readyCount} AS ready_count
  |]

-- | A key that sorts the jobs of a group as a claim takes them: retried first, then by
-- priority and id. @col@ prefixes each column.
claimOrderKey :: Text -> Text
claimOrderKey col = [text|ARRAY[-${col}attempts::bigint, ${col}priority::bigint, ${col}id]|]

readyCountAggregate :: Text -> Text
readyCountAggregate col =
  let ready = readyPredicate col
   in [text|COUNT(*) FILTER (WHERE ${ready})|]

scheduledDueAggregate :: Text -> Text
scheduledDueAggregate col =
  let scheduled = scheduledPredicate col
   in [text|MIN(${col}not_visible_until) FILTER (WHERE ${scheduled})|]

-- | When a group next has claimable work, given its ready count, its earliest scheduled
-- deadline and its live lease deadline. Ready work is due when the lease ends, even if the
-- leased job is cancelled or out of attempts and not due itself.
groupDue :: Text -> Text -> Text -> Text
groupDue readyCount scheduledDue leaseEnd =
  [text|LEAST(${scheduledDue}, CASE WHEN ${readyCount} > 0 THEN ${leaseEnd} END)|]

-- | Whether a job counts toward its group's ready total. @col@ prefixes each column.
readyPredicate :: Text -> Text
readyPredicate = summaryPredicate "IS NULL"

-- | Whether a job's deadline counts toward its group's next due time. @col@ prefixes
-- each column.
scheduledPredicate :: Text -> Text
scheduledPredicate = summaryPredicate "IS NOT NULL"

-- | A live, unsuspended job with attempts left whose @not_visible_until@ passes @visibility@.
summaryPredicate :: Text -> Text -> Text
summaryPredicate visibility col =
  let attemptsLeft = attemptsLeftSQL col
   in [text|${col}not_visible_until ${visibility} AND NOT ${col}suspended AND ${col}cancel_requested_at IS NULL AND ${attemptsLeft}|]

-- | Whether a job still holds its group's in-flight slot. @col@ prefixes each column.
inFlightPredicate :: Text -> Text
inFlightPredicate col =
  [text|${col}not_visible_until > NOW() AND NOT ${col}suspended AND (${col}attempts > 0 OR ${col}throttled_until > NOW())|]

-- | Whether an updated row changes a value some group summary reads, its
-- @group_key@ aside.
summaryValueChanged :: Text
summaryValueChanged =
  "n.priority IS DISTINCT FROM o.priority"
    <> " OR n.not_visible_until IS DISTINCT FROM o.not_visible_until"
    <> " OR n.suspended IS DISTINCT FROM o.suspended"
    <> " OR n.attempts IS DISTINCT FROM o.attempts"
    <> " OR n.max_attempts IS DISTINCT FROM o.max_attempts"
    <> " OR n.cancel_requested_at IS DISTINCT FROM o.cancel_requested_at"
    <> " OR n.throttled_until IS DISTINCT FROM o.throttled_until"

-- | How a summary update gets the rank of each group's next ready job.
data ReadyRank
  = -- | Keep the stored rank. Only for a statement that changes no ready job. A lookup costs
    -- time in each call, also when its result is not used.
    KeepRank
  | -- | Look the rank up. The lookup reads past the hidden jobs that come before the ready one.
    FindRank

-- | Apply a group's count deltas and replace the extrema with indexed
-- lookups. @deltaRows@ supplies @group_key@, @count_delta@ and @ready_delta@. Each
-- lookup stops at its first match. A group whose summary comes out unchanged keeps its row.
groupsSnapshotUpdate :: ReadyRank -> Text -> Text -> Text -> Text
groupsSnapshotUpdate readyRank groupsTbl tbl deltaRows =
  let scheduled = scheduledPredicate "q."
      inFlight = inFlightPredicate "q."
      emptied = "hp.priority IS NULL"
      readyCount = [text|CASE WHEN ${emptied} THEN 0 ELSE GREATEST(0, g0.ready_count + d.ready_delta) END|]
      due = groupDue readyCount "nd.not_visible_until" "fi.not_visible_until"
      (rankSource, rankLookup) = case readyRank of
        KeepRank -> ("g0", "")
        FindRank -> ("rh", "\n" <> nextReadyLateral tbl)
   in [text|
    WITH t AS (
      SELECT g0.group_key,
        CASE WHEN ${emptied} THEN 0 ELSE GREATEST(0, g0.job_count + d.count_delta) END AS job_count,
        ${readyCount} AS ready_count,
        COALESCE(hp.priority, 0) AS min_priority,
        ${rankSource}.ready_priority,
        ${rankSource}.ready_id,
        ${due} AS next_due,
        fi.not_visible_until AS in_flight_until
      FROM (
        ${deltaRows}
      ) d
      JOIN ${groupsTbl} g0 ON g0.group_key = d.group_key
      LEFT JOIN LATERAL (
        SELECT q.priority FROM ${tbl} q
        WHERE q.group_key = d.group_key
        ORDER BY q.priority ASC, q.id ASC LIMIT 1
      ) hp ON TRUE${rankLookup}
      LEFT JOIN LATERAL (
        SELECT q.not_visible_until FROM ${tbl} q
        WHERE q.group_key = d.group_key AND ${scheduled}
        ORDER BY q.not_visible_until ASC LIMIT 1
      ) nd ON TRUE
      LEFT JOIN LATERAL (
        SELECT q.not_visible_until FROM ${tbl} q
        WHERE q.group_key = d.group_key AND ${inFlight}
        ORDER BY q.not_visible_until DESC NULLS LAST LIMIT 1
      ) fi ON TRUE
    )
    UPDATE ${groupsTbl} g
    SET job_count = t.job_count,
      ready_count = t.ready_count,
      min_priority = t.min_priority,
      ready_priority = t.ready_priority,
      ready_id = t.ready_id,
      next_due = t.next_due,
      in_flight_until = t.in_flight_until
    FROM t
    WHERE g.group_key = t.group_key
      AND (g.job_count, g.ready_count, g.min_priority, g.ready_priority, g.ready_id, g.next_due, g.in_flight_until)
          IS DISTINCT FROM (t.job_count, t.ready_count, t.min_priority, t.ready_priority, t.ready_id, t.next_due, t.in_flight_until);
  |]

-- | A join that finds the next ready job of each group in alias @d@, in claim order.
nextReadyLateral :: Text -> Text
nextReadyLateral tbl =
  let ready = readyPredicate "q."
   in [text|
    LEFT JOIN LATERAL (
      SELECT head.priority AS ready_priority, head.id AS ready_id
      FROM (
        (
          SELECT q.attempts, q.priority, q.id FROM ${tbl} q
          WHERE q.group_key = d.group_key AND q.attempts > 0 AND ${ready}
          ORDER BY q.attempts DESC, q.priority ASC, q.id ASC LIMIT 1
        )
        UNION ALL
        (
          SELECT q.attempts, q.priority, q.id FROM ${tbl} q
          WHERE q.group_key = d.group_key AND q.attempts = 0 AND ${ready}
          ORDER BY q.priority ASC, q.id ASC LIMIT 1
        )
      ) head
      ORDER BY head.attempts DESC, head.priority ASC, head.id ASC LIMIT 1
    ) rh ON TRUE
  |]

-- | Removed rows leave their group summary. A finished job was not ready, so its group keeps
-- the rank of the next ready job.
groupsDeleteFunction :: Text -> Text -> Text -> Text
groupsDeleteFunction funcName groupsTbl tbl =
  let ready = readyPredicate ""
      lockRows = groupsLock groupsTbl "SELECT group_key FROM old_table WHERE group_key IS NOT NULL"
      keepUpdate = removeUpdate KeepRank
      findUpdate = removeUpdate FindRank
      removeUpdate readyRank =
        groupsSnapshotUpdate
          readyRank
          groupsTbl
          tbl
          [text|
            SELECT group_key, (-COUNT(*))::int AS count_delta,
              (-COUNT(*) FILTER (WHERE ${ready}))::int AS ready_delta
            FROM old_table WHERE group_key IS NOT NULL GROUP BY group_key
          |]
   in [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM old_table WHERE group_key IS NOT NULL LIMIT 1) THEN
        RETURN NULL;
      END IF;

      ${lockRows}
      IF EXISTS (SELECT 1 FROM old_table WHERE group_key IS NOT NULL AND ${ready} LIMIT 1) THEN
        ${findUpdate}
      ELSE
        ${keepUpdate}
      END IF;
      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

-- | Whether an updated row only pushed out its own lease: same group, holder and
-- claim, every other summary input unchanged. NULL when either deadline is NULL.
leaseExtendedPredicate :: Text
leaseExtendedPredicate =
  "(n.group_key IS NOT DISTINCT FROM o.group_key"
    <> " AND n.claimed_by IS NOT NULL AND n.claimed_by IS NOT DISTINCT FROM o.claimed_by"
    <> " AND n.claim_seq = o.claim_seq"
    <> " AND n.not_visible_until > o.not_visible_until"
    <> " AND n.priority IS NOT DISTINCT FROM o.priority"
    <> " AND n.suspended IS NOT DISTINCT FROM o.suspended"
    <> " AND n.attempts IS NOT DISTINCT FROM o.attempts"
    <> " AND n.max_attempts IS NOT DISTINCT FROM o.max_attempts"
    <> " AND n.cancel_requested_at IS NOT DISTINCT FROM o.cancel_requested_at"
    <> " AND n.throttled_until IS NOT DISTINCT FROM o.throttled_until)"

-- | Updated rows keep their group unless a dedup replace moved them. A moved row
-- leaves the old summary and merges into the new one. Counts come from the
-- transition tables. Everything else comes from the snapshot lookups. A statement
-- that only extends leases skips each summary another transaction holds, which the
-- next extension or the reaper corrects.
groupsUpdateFunction :: Text -> Text -> Text -> Text
groupsUpdateFunction funcName groupsTbl tbl =
  let valueChanged = summaryValueChanged
      leaseExtended = leaseExtendedPredicate
      changed = "n.group_key IS DISTINCT FROM o.group_key OR " <> valueChanged
      readyOld = readyPredicate "o."
      readyNew = readyPredicate "n."
      aggsN = groupAggregates "n."
      mergeSet = groupsMergeSet groupsTbl tbl
      lockRows =
        groupsCreateLock
          groupsTbl
          [text|
            SELECT group_key
            FROM new_table
            WHERE group_key IS NOT NULL
            UNION
            SELECT group_key
            FROM old_table
            WHERE group_key IS NOT NULL
          |]
      departureUpdate =
        groupsSnapshotUpdate
          FindRank
          groupsTbl
          tbl
          [text|
            SELECT o.group_key, (-COUNT(*))::int AS count_delta,
              (-COUNT(*) FILTER (WHERE ${readyOld}))::int AS ready_delta
            FROM old_table o JOIN new_table n ON n.id = o.id
            WHERE o.group_key IS NOT NULL AND o.group_key IS DISTINCT FROM n.group_key
            GROUP BY o.group_key
          |]
      arrivalUpdate =
        groupsSnapshotUpdate
          FindRank
          groupsTbl
          tbl
          [text|
            SELECT n.group_key, 0 AS count_delta, 0 AS ready_delta
            FROM new_table n JOIN old_table o ON o.id = n.id
            WHERE n.group_key IS NOT NULL AND o.group_key IS DISTINCT FROM n.group_key
            GROUP BY n.group_key
          |]
      extendedLock =
        [text|
          SELECT array_agg(free.group_key) INTO held_keys
          FROM (
            SELECT held.group_key FROM ${groupsTbl} held
            WHERE held.group_key IN (
              SELECT n.group_key FROM new_table n JOIN old_table o ON o.id = n.id
              WHERE n.group_key IS NOT NULL AND (${changed})
            )
            ORDER BY held.group_key
            FOR UPDATE SKIP LOCKED
          ) free
        |]
      extendedUpdate =
        groupsSnapshotUpdate
          KeepRank
          groupsTbl
          tbl
          "SELECT held.group_key, 0 AS count_delta, 0 AS ready_delta FROM unnest(held_keys) AS held(group_key)"
      sameGroupUpdate =
        groupsSnapshotUpdate
          FindRank
          groupsTbl
          tbl
          [text|
            SELECT n.group_key, 0 AS count_delta,
              SUM((${readyNew})::int - (${readyOld})::int)::int AS ready_delta
            FROM new_table n JOIN old_table o ON o.id = n.id
            WHERE n.group_key IS NOT NULL
              AND n.group_key IS NOT DISTINCT FROM o.group_key
              AND (${valueChanged})
            GROUP BY n.group_key
          |]
   in [text|
    CREATE OR REPLACE FUNCTION ${funcName}()
    RETURNS TRIGGER AS ${dollarQuote}
    DECLARE
      held_keys text[];
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM new_table WHERE group_key IS NOT NULL LIMIT 1)
         AND NOT EXISTS (SELECT 1 FROM old_table WHERE group_key IS NOT NULL LIMIT 1) THEN
        RETURN NULL;
      END IF;

      IF NOT EXISTS (
        SELECT 1 FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE (n.group_key IS NOT NULL OR o.group_key IS NOT NULL)
          AND (${changed})
        LIMIT 1
      ) THEN
        RETURN NULL;
      END IF;

      IF NOT EXISTS (
        SELECT 1 FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE (n.group_key IS NOT NULL OR o.group_key IS NOT NULL)
          AND (${changed})
          AND NOT COALESCE(${leaseExtended}, FALSE)
        LIMIT 1
      ) THEN
        ${extendedLock};
        IF held_keys IS NOT NULL THEN
          ${extendedUpdate}
        END IF;
        RETURN NULL;
      END IF;

      ${lockRows}
      IF EXISTS (
        SELECT 1 FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE o.group_key IS DISTINCT FROM n.group_key LIMIT 1
      ) THEN
        ${departureUpdate}

        INSERT INTO ${groupsTbl} (group_key, min_priority, ready_priority, ready_id, job_count, ready_count, next_due)
        SELECT n.group_key,
          ${aggsN}
        FROM new_table n JOIN old_table o ON o.id = n.id
        WHERE n.group_key IS NOT NULL AND o.group_key IS DISTINCT FROM n.group_key
        GROUP BY n.group_key ORDER BY n.group_key
        ON CONFLICT (group_key) DO UPDATE SET ${mergeSet};

        ${arrivalUpdate}
      END IF;
      ${sameGroupUpdate}
      RETURN NULL;
    END;
    ${dollarQuote} LANGUAGE plpgsql;
  |]

-- | Group maintenance with indexed extremum replacement. Transition tables
-- supply count deltas. No update or delete scans all rows in an affected group.
createGroupsTriggerFunctionsSQL :: SchemaName -> TableName -> Text
createGroupsTriggerFunctionsSQL schemaName tableName =
  let groupsTbl = jobQueueGroupsTable schemaName tableName
      tbl = jobQueueTable schemaName tableName
      baseName = groupsTriggerBase tableName
      (funcInsert, funcDelete, funcUpdate) = maintenanceFunctionNames schemaName baseName
   in T.unlines
        [ groupsInsertFunction funcInsert groupsTbl tbl
        , groupsDeleteFunction funcDelete groupsTbl tbl
        , groupsUpdateFunction funcUpdate groupsTbl tbl
        , stampTriggerFunctionsSQL groupsTriggerFunctionsVersion [funcInsert, funcDelete, funcUpdate]
        ]

-- | The version stamped on the functions 'createGroupsTriggerFunctionsSQL' installs. Raise it with
-- any change to that SQL. The tracked migration takes its name from it.
groupsTriggerFunctionsVersion :: Int
groupsTriggerFunctionsVersion = 16

-- | The three statement-level AFTER triggers calling a queue's groups maintenance
-- functions, each handed its affected rows through a transition table.
createGroupsTriggersSQL :: SchemaName -> TableName -> Text
createGroupsTriggersSQL schemaName tableName =
  createMaintenanceTriggersSQL schemaName (jobQueueTable schemaName tableName) base base
  where
    base = groupsTriggerBase tableName

-- | Base name of a queue's groups trigger functions and triggers.
groupsTriggerBase :: TableName -> Text
groupsTriggerBase tableName = "maintain_" <> tableName <> "_groups"
