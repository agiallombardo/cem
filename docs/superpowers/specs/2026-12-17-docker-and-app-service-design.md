# Docker launch with native Azure App Service — design

Status: draft for approval. Date: 2026-12-17.

> **Superseded in part, 2026-12-18.** The extension decisions below (migration `0009` enabling `timescaledb`, `vector` and
> `age`, and Azure steps that must come before `cem db upgrade`) no longer hold: migrations 0001 to 0009 were squashed into one
> baseline and the three extensions became optional. They are created by `cem db extensions enable`, which is not a migration,
> and only `pg_trgm` and `btree_gist` must be allow-listed before `cem db upgrade`. See the README ("Optional extensions") and
> `docs/deploy-azure-app-service.md`. The Docker and App Service decisions are unchanged.

## Intent

Launch CEM in Docker while Azure keeps running it on App Service's built-in Python runtime.
Docker is an additional way to run it, not the Azure deployment artifact.
Move to PostgreSQL 18, and support the TimescaleDB and pgvector extensions.

## Approaches

| | What Azure runs | Trade-off |
|---|---|---|
| **A. Built-in Python, plus Docker (chosen)** | Source on App Service's Python runtime | Two environments that can drift |
| B. Custom container | The Docker image (Web App for Containers) | One artifact, but no built-in runtime and a registry to run |

## Design

**Shared by both, to limit drift**
- Python 3.12 (the version ruff and mypy already target).
- Dependencies from `uv.lock`. App Service's build uses uv when `pyproject.toml` and `uv.lock` are both
  deployed and there is no `requirements.txt`.
- One script per process in `scripts/run/`: `api.sh`, `worker.sh`, `scheduler.sh`. Each ends in `exec`, so
  SIGTERM reaches the process and the worker's shutdown grace works. Each runs from the source tree
  (`PYTHONPATH=src`), because `cem db upgrade` finds `alembic.ini` relative to the source.

**PostgreSQL 18 with TimescaleDB and pgvector**
- Docker: `timescale/timescaledb:2.24.0-pg18-oss` replaces `postgres:17`. It is the Apache-2 edition and the
  version Azure offers for PostgreSQL 18, and its Dockerfile also installs pgvector (Azure: 0.8.7; the
  image's pgvector version is checked at build).
- The data volume gets a new name and mounts at `/var/lib/postgresql`, as version 18 images expect. The old
  PostgreSQL 17 volume is left untouched and its data is not carried over.
- Migration `0009` runs `CREATE EXTENSION IF NOT EXISTS` for `timescaledb` and `vector`.
- Azure, **before** `cem db upgrade`: add both names to `azure.extensions`, add `timescaledb` to
  `shared_preload_libraries`, and restart the server. Otherwise migration `0009` fails.
- Enabled only. No table becomes a hypertable and no vector column is added. The schema design's decision
  not to use TimescaleDB for the alert tables stands until you change it.
- README, schema design and `cem-schema-view.html` are updated to say 18 and list the extensions.

**Graph, vector and keyword search** (added on request, 2026-12-17)
- Graph: Apache AGE. Azure offers 1.8.1 for PostgreSQL 18 and needs it in `azure.extensions` and
  `shared_preload_libraries`. Docker builds AGE into the database image; migration `0009` enables it.
- Vector: `vector` in both. `pg_diskann` is listed on Azure but no self-hosted build is established, so it is
  an optional Azure step in the guide and no migration creates it.
- Fusion ranking (for example reciprocal rank fusion) is a query, not an extension.
- Keyword ranking: **decided 2026-12-17**, PostgreSQL's built-in text search (`tsvector`, `ts_rank_cd`), fused
  with vector results by reciprocal rank fusion, as `threat-to-detection-graph` does. This is not BM25 or
  BM25F. No extension, and no search tables or queries in this change: what text CEM would index is not
  settled, and CEM does not currently keep source content.
- The image is Alpine-based, so text sort order can differ from Azure's in local runs.

**Docker**
- `Dockerfile`: one image, dev dependencies left out, non-root user.
- `.dockerignore`: keeps `.env`, `.git`, `.venv` and caches out of the image.
- `docker-compose.yml`: the `postgres` service (new image), plus `migrate` (runs once, then exits), `api`,
  `worker` and `scheduler`. The new ones sit behind an `app` profile, so `make db-up` behaves as it does now.
  `docker compose --profile app up --build` starts everything.
- The API port is published on `127.0.0.1` only, because `cem serve` is plain HTTP.
- Compose sets `CEM_ENVIRONMENT=dev`. API keys come from your `.env`; none are written into the repository.

**Azure App Service (built-in Python)**
- Startup command: `scripts/run/api.sh`.
- Worker and scheduler: two continuous WebJobs that call the same scripts. The scheduler is set to one
  instance, the worker to all instances. Needs Always On (Basic plan or higher).
- Migrations stay a deliberate step (`cem db upgrade`), never run at app start.
- A deployment guide lists the app settings, the health check path (`/api/v1/health/ready`) and the steps.
  No infrastructure-as-code and no CI pipeline in this change.

**Why WebJobs for the worker and scheduler:** they are App Service's own feature for background processes and
are restarted if they exit. Starting all three from the startup script is less to set up, but a dead worker
would go unnoticed while the API stays healthy.

## OpenRouter client (added on request, 2026-12-17)

- `src/cem/llm/openrouter.py`: chat and embeddings over the `httpx` dependency CEM already has.
- Settings `CEM_OPENROUTER_API_KEY`, `CEM_OPENROUTER_CHAT_MODEL`, `CEM_OPENROUTER_EMBEDDING_MODEL`. All
  optional; the app starts without them and a call without them fails with a clear error.
- **No caller.** No route, worker or job uses it, so no CEM data is sent anywhere. What it is used for is a
  later decision.
- The key and the text sent or received are never logged or put in error messages. Tests use a fake transport.

## As built

- The local database image is built from the Timescale image with Apache AGE added. It has TimescaleDB
  2.24.0, pgvector 0.8.1 and AGE 1.8.0; Azure lists 0.8.7 and 1.8.1 for the last two.
- With `age` preloaded, a database without the extension refuses `TRUNCATE`. On a shared Azure server this
  affects every database on it until each has the extension. See the deployment guide.

## Verification

- Build the image, start the stack, and check that migrations apply, both health routes answer, and the worker
  and scheduler stay up and stop cleanly.
- Existing lint and unit tests still pass.
- Integration and schema tests pass on PostgreSQL 18, which this project has not been recorded as running on.
- **Not verifiable here:** anything on a live App Service. The riskiest point is whether a WebJob sees the
  app's source and installed packages, since the built app is served from a temporary directory. The guide
  will mark the Azure steps as untested.

## Out of scope

The dlt ingestion branch (`claude/dlt-ingestion-migration-e9d2d7`), Cube, Entra sign-in, infrastructure as code.

## Sources

- <https://learn.microsoft.com/en-us/azure/app-service/configure-language-python>
- <https://learn.microsoft.com/en-us/azure/app-service/webjobs-create>
- <https://learn.microsoft.com/en-us/azure/postgresql/extensions/concepts-extensions-versions>
- <https://learn.microsoft.com/en-us/azure/postgresql/extensions/concepts-extensions-considerations>
- <https://raw.githubusercontent.com/timescale/timescaledb-docker/main/Dockerfile>
