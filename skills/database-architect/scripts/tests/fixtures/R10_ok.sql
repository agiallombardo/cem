SET lock_timeout = '3s';
-- ddl-lint: ignore the table is empty and locked out by the deploy window
ALTER TABLE bookings ADD CONSTRAINT no_overlap EXCLUDE USING gist (r WITH =);
ALTER TABLE rooms ADD CONSTRAINT no_overlap2 EXCLUDE USING gist (r WITH =); -- ddl-lint: ignore trailing comments are not pragmas
ALTER TABLE halls ADD CONSTRAINT no_overlap3 EXCLUDE USING gist (r WITH =);
-- ddl-lint: ignore staging table, the loader adds the key
CREATE TABLE stg (id bigint PRIMARY KEY, a int);
