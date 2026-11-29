SET lock_timeout = '3s';
CREATE TABLE foo (id bigint PRIMARY KEY, created_at timestamptz);
ALTER TABLE IF EXISTS ONLY foo ADD COLUMN x text NOT NULL;
