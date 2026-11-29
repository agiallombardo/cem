-- ddl-lint: ignore staging table, the loader adds the key
CREATE TABLE nopk (a int, created_at timestamptz);
BEGIN;
-- ddl-lint: ignore built outside the deploy window
CREATE INDEX CONCURRENTLY i ON t (a);
COMMIT;
