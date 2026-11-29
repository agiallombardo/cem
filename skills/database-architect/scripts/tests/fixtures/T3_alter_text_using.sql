SET lock_timeout = '3s';
ALTER TABLE t ALTER COLUMN d TYPE text USING d::text;
