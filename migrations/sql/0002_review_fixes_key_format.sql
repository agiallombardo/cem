-- 0002 companion: core.source_system.key_format (item 5 of 0002_review_fixes.sql). Its own transaction, committed by
-- migrations/versions/0002_review_fixes.py BEFORE 0002_review_fixes.sql runs, so that the ACCESS EXCLUSIVE lock on
-- core.source_system is never held together with a lock on landing.ingest_job (lock-order deadlock with ingest page
-- transactions, see the header of that file).
--
--   * ALTER TABLE core.source_system ADD COLUMN key_format text NOT NULL DEFAULT 'plain': ACCESS EXCLUSIVE. The default
--     is a constant: catalog only, no rewrite, milliseconds once the lock is granted. Getting the lock queues behind
--     every transaction that has written a row with a foreign key to core.source_system or looked one up, and
--     everything that arrives after the request queues behind it: drain the ingest workers for the whole migration.
--   * ALTER TABLE ... ADD CONSTRAINT source_system_key_format_check CHECK (...) NOT VALID: ACCESS EXCLUSIVE, no scan.
--     The wrapper runs VALIDATE CONSTRAINT after this transaction committed (SHARE UPDATE EXCLUSIVE; one row per
--     source system). Until then the check guards every new or updated row.
--   * UPDATE core.source_system SET key_format = 'sf_id' WHERE code = 'salesforce': ROW EXCLUSIVE and a row lock on at
--     most one row. It fires the table's triggers (updated_at is stamped; the UTC guard demands timezone 'UTC' and
--     datestyle 'ISO, MDY', set below, as every writer must). The only row that is migrated by code is the Salesforce example,
--     because that is how matching behaved before; a system registered later states its key_format itself.
--
-- Re-runnable: ADD COLUMN IF NOT EXISTS, the constraint only when missing, the UPDATE only where it changes a row.
-- No BEGIN/COMMIT: the wrapper runs this inside Alembic's transaction.

SET LOCAL lock_timeout = '3s';
SET LOCAL timezone = 'UTC';
SET LOCAL datestyle = 'ISO, MDY';

-- How the keys of a system are compared: 'plain' = case-insensitively; 'sf_id' = Salesforce ids, in their
-- 18-character form, lower-cased (see core.lookup_by_any_id). Constant default: catalog-only add, no rewrite.
-- ddl-lint: ignore 'plain' is true for every existing system (matching was case-insensitive); the one salesforce row is set to 'sf_id' below
ALTER TABLE core.source_system ADD COLUMN IF NOT EXISTS key_format text NOT NULL DEFAULT 'plain';
-- NOT VALID: VALIDATE runs in migrations/versions/0002_review_fixes.py (autocommit, after this commits).
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_constraint
                 WHERE conrelid = 'core.source_system'::regclass
                   AND conname = 'source_system_key_format_check') THEN
    ALTER TABLE core.source_system ADD CONSTRAINT source_system_key_format_check
      CHECK (key_format IN ('plain', 'sf_id')) NOT VALID;
  END IF;
END $$;

-- ddl-lint: ignore one row at most (WHERE code = 'salesforce' on a table of a handful of systems)
UPDATE core.source_system SET key_format = 'sf_id' WHERE code = 'salesforce' AND key_format <> 'sf_id';
