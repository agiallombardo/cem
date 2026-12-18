-- 0009: enable TimescaleDB, pgvector and Apache AGE. Enabled only: no table becomes a hypertable, no
-- vector column is added and no graph is created (schema design, section 4.1).
-- The server must allow all three first. On Azure: azure.extensions lists timescaledb, vector and age,
-- shared_preload_libraries includes timescaledb and age, and the server is restarted
-- (docs/deploy-azure-app-service.md). Runs in the migration's one transaction: a refusal leaves none of them.
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS age;
