-- 0007 reject dedupe — a bad item that is re-read on every run leaves ONE open row in
-- landing.rejected_row, not one per run. Owner decisions 2026-12-01; the schema design's open
-- question 5 (docs/superpowers/specs/2026-11-27-cem-schema-design.md) is answered by this file.
--
-- Same open reject = same source_system_id, entity, source_key and reason (a usable key, not yet
-- resolved). A reject without a usable key (NULL, blank, or longer than 2048 bytes) is never merged:
-- it is always recorded. Counters are unchanged: load_batch.rows_rejected,
-- v_feed_health.reject_ratio_24h and job progress still count every refused row of every run; only
-- the rows that wait for a person to resolve them are merged.
--
-- Deploy order: GRANT first, then deploy the new code and replace EVERY worker and scheduler, then
-- migrate (README "Deploying migrations", steps 1 to 6). The new code asks whether the index exists
-- and works either way (without it, it inserts as before). With the index it also needs SELECT and
-- UPDATE (payload, load_batch_id) on landing.rejected_row besides INSERT: grant them to the loader
-- role BEFORE this migration, or every page with a keyed reject fails once the index exists (the
-- code-first window looks healthy). Code from before this change on a migrated database would hit
-- the unique index on its plain INSERT and fail the page, in the batch insert and again in the
-- row-by-row retry. So after this migration the code cannot go back to a version before this
-- change, unless the index is dropped: DROP INDEX landing.rejected_row_open_key_idx lets older code
-- run again (and the new code runs without it), at the price that dedupe is off and duplicates
-- accumulate. `cem db upgrade` will NOT rebuild it (the database stays stamped 0007): to restore
-- it, resolve the extras and build the index by running this file's SQL by hand
-- (psql "${CEM_DATABASE_URL/+psycopg/}" -v ON_ERROR_STOP=1 -1 -f migrations/sql/0007_reject_dedupe.sql: the exit
-- code is non-zero if it fails). A page that checked the index just before the drop fails once
-- (SQLSTATE 42P10) and is retried. An index of this name that is invalid or defined differently
-- (for example left by a failed CREATE INDEX CONCURRENTLY) cannot be used by the code's ON CONFLICT:
-- the page fails (RejectIndexUnusableError, or 42P10) until it is dropped.
--
-- What it does, in one transaction (migrations/env.py runs one transaction per migration; Alembic's
-- own, so nothing here can half-apply: if the index cannot be built the UPDATE below rolls back too):
--   1. SET LOCAL lock_timeout, timezone and datestyle, then
--      LOCK TABLE landing.rejected_row IN SHARE ROW EXCLUSIVE MODE. The timezone and datestyle are
--      what the table's UTC guard trigger (utc_guard) demands of every write, even one that changes
--      no row; the session of `cem db upgrade` is not set to UTC by anything else.
--   2. Every open group of the same source system, entity, key and reason keeps its NEWEST row,
--      ordered by (rejected_at, rejected_row_id); the other open rows get resolved_at = now() (all
--      of them the same value: the migration's transaction time). Nothing is deleted: the extras
--      stay in the table, resolved, with their own payload, load_batch_id and rejected_at. If the
--      kept row has no payload (SQL NULL or JSON null) and an older row of the group has one, the
--      newest such payload and its load_batch_id are copied onto the kept row (a missing payload
--      never replaces a stored one, here as in the code); its rejected_at stays its own.
--   3. CREATE UNIQUE INDEX rejected_row_open_key_idx, partial (see the predicate below).
-- rejected_row_open_idx stays: the open count (v_feed_health) and the age order use it.
--
-- Index predicate: resolved_at IS NULL AND source_key ~ '[^<whitespace>]' AND
-- octet_length(source_key) <= 2048, the whitespace spelled out below as exactly the characters of
-- Python's str.strip(), so it does not depend on the database's locale. The code applies the same
-- rule (blank keys become NULL there), and one text of the predicate is used in the index, in step 2,
-- in the code's ON CONFLICT and prefilter, and in the README's pre-flight. Rows outside it are
-- neither resolved by step 2 nor indexed, so they cannot fail the build: a blank key is no identity,
-- and distinct blank-key rejects stay open as they are; a key over 2048 bytes (rows of older code or
-- written by hand; the runner clips keys to 512 characters, 2048 bytes in UTF-8, today) cannot go
-- into a btree entry.
--
-- Old clipped keys: before this change an overlong key was stored as its first 511 characters and
-- "…". Different items can share such a key, and step 2 merges those open rows like any others (the
-- newest stays); the new clip ("…#" and a digest) never matches the old form, see the README.
--
-- Index key: (source_system_id, entity, source_key, md5(reason)). Loader reasons are unbounded text
-- (a database error text can be long), so the reason enters the index as its md5, which makes a
-- distinct-reason collision astronomically unlikely, not impossible: such a pair would fail this
-- build (rolling it back); the code collapses reasons by their md5 as well, so afterwards it would
-- keep one of such a pair. md5() needs a PostgreSQL whose OpenSSL is not in FIPS mode (there it
-- raises an error, here and in the code). With the key at most 2048 bytes and the md5, the entry
-- stays below the btree's 2704-byte limit as long as the entity (a feed's name, a few bytes;
-- landing.feed.entity has no length limit, and neither is checked here) is shorter than about 600
-- bytes: measured on PostgreSQL 17 with incompressible keys of 512 four-byte characters, a 600-byte
-- entity fits and a 650-byte one does not ("index row size exceeds btree version 4 maximum"). The
-- key is not hashed too, so that two keys can never be taken for one (md5 collisions are cheap).
-- tests/integration/test_reject_dedupe_db.py builds the largest key and an index entry at the limit.
--
-- Locks and how long: LOCK TABLE ... SHARE ROW EXCLUSIVE conflicts with every writer of the table
-- (INSERT, UPDATE, DELETE take ROW EXCLUSIVE) and with VACUUM; it does NOT block readers (SELECT, the
-- feed health view, the API). So, from this point until the transaction commits, rejects' writers (a
-- loader recording a reject; a person or job resolving one) WAIT; no reader waits. The duration is
-- one scan of the table for the UPDATE plus one build of the index over its open rows, and it grows
-- with the table's size and with the number of duplicates (every resolved extra, and every kept row
-- that takes a payload, is a new row version, so the table can more than double: run
-- VACUUM (ANALYZE) landing.rejected_row afterwards). The statement and the index build also need
-- temporary disk. Measured (PostgreSQL 17, tmpfs): 200,000 open rows without duplicates 0.6 s, 80 to
-- 95 MB, 99 MB of temporary files; 400,000 rows with 200,000 extras 2.0 s, 166 to 278 MB, 232 MB
-- temporary; 100,000 keys each with an old payload and a newest row without one 1.5 s, 52 to 156 MB,
-- 86 MB temporary. An entity name too long for the index entry (see above) fails the build with
-- ProgramLimitExceeded: not retryable, shorten the name. The wait for the lock is bounded by
-- lock_timeout ('5s'): if a long transaction holds a conflicting lock the migration fails at once
-- (the CLI prints `error: database_unavailable: LockNotAvailable`) and a re-run is safe. A loader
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
SET LOCAL timezone = 'UTC';
SET LOCAL datestyle = 'ISO, MDY';

LOCK TABLE landing.rejected_row IN SHARE ROW EXCLUSIVE MODE;

-- One statement, two parts that touch different rows: the older open rows of each group are resolved,
-- and a kept row without a payload takes the newest payload of its group (and that row's batch).
-- Grouped by the reason itself, which is finer than the index key's md5(reason). `ranked` carries
-- no payload (only a flag), so it stays small even for big payloads.
WITH ranked AS (
  SELECT rejected_row_id, source_system_id, entity, source_key, reason,
         (payload IS NOT NULL AND payload <> 'null'::jsonb) AS has_payload,
         row_number() OVER (
           PARTITION BY source_system_id, entity, source_key, reason
           ORDER BY rejected_at DESC, rejected_row_id DESC
         ) AS newest_first
  FROM landing.rejected_row
  WHERE resolved_at IS NULL AND source_key ~ '[^\u0009-\u000d\u001c-\u001f\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]' AND octet_length(source_key) <= 2048
),
donor AS (
  SELECT DISTINCT ON (source_system_id, entity, source_key, reason)
         source_system_id, entity, source_key, reason, rejected_row_id AS donor_id
  FROM ranked
  WHERE has_payload
  ORDER BY source_system_id, entity, source_key, reason, newest_first
),
resolved AS (
  UPDATE landing.rejected_row r SET resolved_at = now()
  FROM ranked k
  WHERE r.rejected_row_id = k.rejected_row_id AND k.newest_first > 1
  RETURNING r.rejected_row_id
)
UPDATE landing.rejected_row r SET payload = o.payload, load_batch_id = o.load_batch_id
FROM ranked k
JOIN donor d ON d.source_system_id = k.source_system_id AND d.entity = k.entity
            AND d.source_key = k.source_key AND d.reason = k.reason
JOIN landing.rejected_row o ON o.rejected_row_id = d.donor_id
WHERE r.rejected_row_id = k.rejected_row_id AND k.newest_first = 1 AND NOT k.has_payload;

-- At most one open row per key and reason. The code relies on the index (its upsert names these
-- columns and this predicate), and its prefilter (which rows are already open) is limited to the page's own keys.
CREATE UNIQUE INDEX rejected_row_open_key_idx
  ON landing.rejected_row (source_system_id, entity, source_key, md5(reason))
  WHERE resolved_at IS NULL AND source_key ~ '[^\u0009-\u000d\u001c-\u001f\u0020\u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]' AND octet_length(source_key) <= 2048;

COMMENT ON INDEX landing.rejected_row_open_key_idx IS
  '0007: one open rejected row per source key and reason (md5 of the reason: reasons are unbounded)';
