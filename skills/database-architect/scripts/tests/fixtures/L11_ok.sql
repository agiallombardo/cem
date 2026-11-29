SET SESSION lock_timeout = '3s';
ALTER TABLE x ADD COLUMN y text;
RESET lock_timeout;
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE x ADD COLUMN z text;
COMMIT;
