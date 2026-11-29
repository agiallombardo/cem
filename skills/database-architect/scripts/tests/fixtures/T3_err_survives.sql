-- ddl-lint: ignore staging table, the loader adds the key
CREATE TABLE nopk (a int, created_at timestamptz);
-- ddl-lint: ignore believed fine
CREATE TABLE ev (id bigint PRIMARY KEY, at timestamptz NOT NULL, created_at timestamptz) PARTITION BY RANGE (at);
BEGIN;
-- ddl-lint: ignore built outside the deploy window
CREATE INDEX CONCURRENTLY i ON t (a);
COMMIT;
