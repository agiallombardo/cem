# Engine & Topology Selection

## Default: relational

Pick PostgreSQL unless a named constraint says otherwise. Choose something else only when an access pattern from phase 1 demands it — "flexible schema" alone is not a reason (use `jsonb` columns).

| Need | Choice | Why / caveat |
|---|---|---|
| General OLTP, new project | PostgreSQL | constraints, RLS, jsonb, rich indexing, extensions |
| Existing MySQL shop / read-heavy web | MySQL 8 (InnoDB) | no RLS, no partial indexes, no transactional DDL; use `gh-ost`/`pt-online-schema-change` for live ALTERs |
| Embedded, edge, tests, single-writer | SQLite (WAL mode) | one writer at a time; `STRICT` tables; FKs off by default (`PRAGMA foreign_keys=ON`) |
| .NET / enterprise mandate | SQL Server | temporal tables built in |
| Global multi-region writes, strong consistency | CockroachDB / Spanner / YugabyteDB | PG-ish SQL; design PKs to avoid hotspots (no monotonic keys) |
| Cache, sessions, rate limits, queues-lite | Redis | not a system of record; set TTLs and eviction policy |
| Key-value at massive scale, known access patterns | DynamoDB | single-table design; model every query up front; no ad-hoc queries |
| Document-shaped aggregates read whole | MongoDB | design around aggregates; multi-doc transactions are costly |
| Write-heavy wide rows, time-bucketed | Cassandra / ScyllaDB | query-first table per access pattern; no joins |
| Time-series metrics | TimescaleDB / ClickHouse | hypertables / columnar compression, retention policies |
| Analytics / OLAP | ClickHouse, BigQuery, Snowflake, DuckDB | columnar; feed via CDC, don't run OLAP on the OLTP primary |
| Full-text / relevance search | PG `tsvector`+GIN first; OpenSearch/Elasticsearch when ranking/facets outgrow it | search index is derived, never source of truth |
| Graph traversal > 3 hops, variable depth | Neo4j or PG recursive CTE / Apache AGE | most "graphs" are fine as relational |
| Vectors / embeddings | pgvector (HNSW) | dedicated vector DB only at very large scale |

## Scaling ladder (climb only when measured)

1. Right indexes + query fixes (`EXPLAIN ANALYZE`).
2. Connection pooling (pgbouncer transaction mode). Pool size ≈ 2–4 × vCPU on the DB, not per app instance.
3. Vertical scale; tune `shared_buffers`, `work_mem`, autovacuum on hot tables.
4. Read replicas for read-heavy paths — route read-your-writes paths to primary; tolerate replica lag elsewhere.
5. Partitioning (retention, vacuum, pruning) — see `postgres-patterns.md`.
6. Move OLAP off primary (CDC → warehouse).
7. Sharding (Citus, app-level by `tenant_id`) — only when a single primary can't take the writes. Shard key = tenant for SaaS; keeps tenant queries single-shard.

## Sharding strategies

| Strategy | Pros | Cons |
|---|---|---|
| Hash | even spread | resharding moves data; range scans fan out |
| Range | simple, range scans local | hotspot on newest range |
| Directory/tenant map | move big tenants individually | lookup service to maintain |
| Geographic | locality, data residency | cross-region queries hard |

## Replication

Synchronous = no data loss on failover, higher write latency. Async = fast writes, possible loss of last seconds. Semi-sync / quorum = middle. State the RPO/RTO the user needs and map to this.

## Multi-tenancy models

| Model | Isolation | Ops cost | Fits |
|---|---|---|---|
| Shared schema + `tenant_id` + RLS | logical | lowest | thousands of small/medium tenants |
| Schema per tenant | medium | migrations × N schemas; catalog bloat past ~1k | dozens–hundreds of tenants, per-tenant customization |
| Database per tenant | strong; per-tenant restore, residency | highest | few large/regulated tenants |
| Hybrid | shared for most, dedicated for whales | medium | long-tail + enterprise tier |

## Backup & recovery (always state)

PITR (WAL archiving: pgBackRest / managed provider), tested restores, retention period. Logical dumps before irreversible migrations.
