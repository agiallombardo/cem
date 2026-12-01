-- 0007 reject dedupe — a bad item that is re-read on every run leaves ONE open row in
-- landing.rejected_row, not one per run. Owner decisions 2026-12-01; the schema design's open
-- question 5 (docs/superpowers/specs/2026-11-27-cem-schema-design.md) is answered by this file.
--
-- Same open reject = same source_system_id, entity, source_key and reason (key not NULL, not yet
-- resolved). A reject without a key (NULL) is never merged: it is always recorded. Counters are
-- unchanged: load_batch.rows_rejected, v_feed_health.reject_ratio_24h and job progress still count
-- every refused row of every run; only the rows that wait for a person to resolve them are merged.
--
-- Deploy order: deploy the new code and replace EVERY worker first, then migrate. The new code
-- works with and without the index (it checks for an open row itself and inserts with a bare
-- ON CONFLICT DO NOTHING). Code from before this change on a migrated database would hit the unique
-- index on its plain INSERT and fail the page, in the batch insert and again in the row-by-row retry.
--
-- What it does, in one transaction (migrations/env.py runs one transaction per migration; Alembic's
-- own, so nothing here can half-apply: if the index cannot be built the UPDATE below rolls back too):
--   1. SET LOCAL lock_timeout, then LOCK TABLE landing.rejected_row IN SHARE ROW EXCLUSIVE MODE.
--   2. Every open duplicate group keeps its NEWEST row, ordered by (rejected_at, rejected_row_id);
--      the other open rows get resolved_at = now(). Nothing is deleted: the extras stay in the
--      table as resolved history, with their payload and load_batch_id.
--   3. CREATE UNIQUE INDEX rejected_row_open_key_idx, partial: open rows with a key only.
-- rejected_row_open_idx stays: the open count (v_feed_health) and the age order use it.
--
-- Index key: (source_system_id, entity, source_key, md5(reason)). Loader reasons are unbounded text
-- (a database error text can be long), so the reason enters the index as its md5, which makes a
-- distinct-reason collision astronomically unlikely, not impossible: such a pair would fail this
-- build (rolling it back) and, afterwards, the second reject would be dropped as a duplicate by the
-- code. The key is stored as is: a source key is at most 512 characters (MAX_SOURCE_KEY_LENGTH in
-- runner.py, enforced for every key the code writes), 2048 bytes in UTF-8 at most. With the md5 and
-- the entity that stays below the btree's 2704-byte entry limit as long as the entity (a feed's name,
-- a few bytes; landing.feed.entity has no length limit) is shorter than about 600 bytes: measured on
-- PostgreSQL 17 with incompressible keys of 512 four-byte characters, a 600-byte entity fits and a
-- 650-byte one does not ("index row size exceeds btree version 4 maximum"). The key is not hashed
-- too, so that two keys can never be taken for one (md5 collisions are cheap to make).
-- tests/integration/test_reject_dedupe_db.py builds the largest key and an index entry at the limit.
--
-- Locks and how long: LOCK TABLE ... SHARE ROW EXCLUSIVE conflicts with every writer of the table
-- (INSERT, UPDATE, DELETE take ROW EXCLUSIVE) and with VACUUM; it does NOT block readers (SELECT, the
-- feed health view, the API). So, from this point until the transaction commits, rejects' writers (a
-- loader recording a reject; a person or job resolving one) WAIT; no reader waits. The duration is
-- one scan of the table for the UPDATE plus one build of the index over its open rows (both grow
-- with the table's size), and the wait for the lock is bounded by lock_timeout ('5s'): if a long
-- transaction holds a conflicting lock the migration fails at once and a re-run is safe. A loader
-- that is blocked waits inside its page transaction, which on a running feed delays that page by the
-- duration; run the upgrade in a quiet window anyway.
--
-- Why not CREATE UNIQUE INDEX CONCURRENTLY (0003 builds its indexes that way)? A concurrent build
-- of a UNIQUE index fails, and leaves an INVALID index behind, when a duplicate is inserted while
-- it runs; and code from before this change keeps inserting duplicates until its last worker is
-- gone. Under the lock above no writer can add a duplicate between the UPDATE of step 2 and the
-- build of step 3, so the build cannot fail on one, and the table is write-locked for a short time
-- only. The ordinary build also leaves no INVALID leftover.
--
-- Re-runnable: nothing is applied until the transaction commits; CREATE UNIQUE INDEX has no IF NOT
-- EXISTS on purpose: an index of that name that exists is a different one and should be looked at.
-- No BEGIN/COMMIT: migrations/versions/0007_reject_dedupe.py runs this inside Alembic's transaction.

SET LOCAL lock_timeout = '5s';

LOCK TABLE landing.rejected_row IN SHARE ROW EXCLUSIVE MODE;

-- The newest open row of each (source system, entity, key, reason) stays open; the older ones are
-- resolved. Grouped by the reason itself, which is finer than the index key's md5(reason).
UPDATE landing.rejected_row r SET resolved_at = now()
FROM (
  SELECT rejected_row_id,
         row_number() OVER (
           PARTITION BY source_system_id, entity, source_key, reason
           ORDER BY rejected_at DESC, rejected_row_id DESC
         ) AS newest_first
  FROM landing.rejected_row
  WHERE resolved_at IS NULL AND source_key IS NOT NULL
) d
WHERE r.rejected_row_id = d.rejected_row_id AND d.newest_first > 1;

-- At most one open row per key and reason. The code relies on the index only as a backstop (it
-- checks first and inserts with a bare ON CONFLICT DO NOTHING), and its lookups are index probes on it.
CREATE UNIQUE INDEX rejected_row_open_key_idx
  ON landing.rejected_row (source_system_id, entity, source_key, md5(reason))
  WHERE resolved_at IS NULL AND source_key IS NOT NULL;

COMMENT ON INDEX landing.rejected_row_open_key_idx IS
  '0007: one open rejected row per source key and reason (md5 of the reason: reasons are unbounded)';
