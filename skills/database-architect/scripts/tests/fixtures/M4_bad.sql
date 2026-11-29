BEGIN;
SET lock_timeout = '3s';
ROLLBACK;
ALTER TABLE a ADD COLUMN x int;
