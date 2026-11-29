CREATE TABLE n (id bigint PRIMARY KEY, sep text DEFAULT '--', amount float, created_at timestamptz);
BEGIN;
DO $do$ BEGIN PERFORM 1; END $do$;
CREATE INDEX CONCURRENTLY n_sep_idx ON n (sep);
COMMIT;
