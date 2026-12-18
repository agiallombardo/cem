-- 0009: enable TimescaleDB, pgvector and Apache AGE. Enabled only: no table becomes a hypertable, no
-- vector column is added and no graph is created (schema design, section 4.1).
-- The server must allow all three first. On Azure: azure.extensions lists timescaledb, vector and age,
-- shared_preload_libraries includes timescaledb and age, and the server is restarted
-- (docs/deploy-azure-app-service.md). Runs in the migration's one transaction: a refusal leaves none of them.
-- The schema is named: without it they go to the first schema of the role's search_path, and timescaledb
-- cannot be moved. age fixes its own (ag_catalog).
CREATE EXTENSION IF NOT EXISTS timescaledb SCHEMA public;
CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;
CREATE EXTENSION IF NOT EXISTS age;
