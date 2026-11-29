BEGIN;
SELECT pg_catalog.set_config('lock_timeout', '3s', false);
COMMIT;
ALTER TABLE a ADD COLUMN x int;
