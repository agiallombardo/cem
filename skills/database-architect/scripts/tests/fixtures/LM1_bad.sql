SET lock_timeout = '3s';
ALTER TABLE IF EXISTS ONLY bar ADD COLUMN x text NOT NULL;
