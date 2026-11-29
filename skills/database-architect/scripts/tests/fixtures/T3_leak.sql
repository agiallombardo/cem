SET lock_timeout = '3s';
-- ddl-lint: ignore z is a scratch table
ALTER TABLE z ADD CONSTRAINT c CHECK (x > 0) NOT VALID;
ALTER TABLE a ADD CONSTRAINT c CHECK (x > 0) NOT VALID;
ALTER TABLE b VALIDATE CONSTRAINT c;
