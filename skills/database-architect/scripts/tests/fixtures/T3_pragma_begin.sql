-- ddl-lint: ignore a transaction wrapper suppresses nothing
BEGIN;
SELECT 1;
COMMIT;
