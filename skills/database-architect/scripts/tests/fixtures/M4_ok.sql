SELECT set_config('lock_timeout', '3s', false);
ALTER TABLE a ADD COLUMN x int;
BEGIN;
SET lock_timeout = '5s';
COMMIT;
ALTER TABLE a ADD COLUMN y int;
