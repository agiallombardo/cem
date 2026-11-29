BEGIN;
SELECT set_config('lock_timeout', '3s', true);
COMMIT;
ALTER TABLE a ADD COLUMN x int;
