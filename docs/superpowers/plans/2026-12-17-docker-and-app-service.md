# Docker launch with native Azure App Service — plan

**Spec:** `docs/superpowers/specs/2026-12-17-docker-and-app-service-design.md` (approved). Execution: one `builder`
agent implements; the main session verifies; cold review before any push. No commit or push unless asked.

## Global constraints

- Python 3.12. Dependencies from `uv.lock`; no `requirements.txt`, no new Python dependency.
- Database image `timescale/timescaledb:2.24.0-pg18-oss`; volume mounted at `/var/lib/postgresql` under a new name.
- Azure runs built-in Python from source, not the image.
- No hypertables, no vector columns, no infrastructure-as-code, no CI.
- No secret or API key written into the repository.

## Review focus

- SIGTERM must reach the Python process (`exec`, no wrapping shell, not `uv run` at runtime).
- The run scripts must work from any current directory, and where the venv is App Service's rather than `/app/.venv`.
- `make db-up` still starts only Postgres; the app services are behind the `app` profile.
- `0009` against a server where an extension is not allow-listed or preloaded: clear failure, nothing half-applied.
- `.env` must never enter the image.

## Task 1: run scripts

`scripts/run/{api,worker,scheduler}.sh`, executable, POSIX sh, `set -eu`. Each resolves the repository root from its
own path, prepends `<root>/src` to `PYTHONPATH`, and `exec`s `python -m` / the CLI entry with `"$@"` passed through.

- `api.sh`: `cem serve --host "${CEM_HOST:-0.0.0.0}" --port "${PORT:-8000}"`
- `worker.sh`: `cem ingest worker`
- `scheduler.sh`: `cem ingest scheduler`

Test `tests/unit/test_run_scripts.py`: with a fake `python` on `PATH` that records argv and `PYTHONPATH`, each script
run from a temporary directory passes the arguments above and a `PYTHONPATH` starting with `<root>/src`; `PORT` and
extra arguments are honoured. Add `src/cem/__main__.py` if `python -m cem` needs it.

## Task 2: migration 0009

`migrations/sql/0009_extensions.sql` (`CREATE EXTENSION IF NOT EXISTS timescaledb;` and `... vector;`) and
`migrations/versions/0009_extensions.py`, `down_revision = "0008"`, following the existing wrappers and the
forward-fix-only policy. Update whatever tests and schema-test runners assume head is `0008`. Integration test:
after upgrade, `pg_extension` holds both names.

## Task 3: Docker

`Dockerfile` (Python 3.12 slim, `uv sync --frozen --no-dev` in a build stage, source layout kept so `alembic.ini`
resolves, non-root user, default command the API script), `.dockerignore`, and `docker-compose.yml` per the spec:
`postgres` (new image, `shared_preload_libraries` includes `timescaledb`), `migrate` (`cem db upgrade`), `api`
(published on `127.0.0.1:${CEM_API_PORT:-8000}`, healthcheck on `/api/v1/health/ready`), `worker`, `scheduler`.
The last four are in profile `app`, wait for `postgres` healthy and `migrate` completed, set
`CEM_ENVIRONMENT=dev` and a `CEM_DATABASE_URL` that names host `postgres`, and take `CEM_API_KEYS` from the
environment. `worker` and `scheduler` get a `stop_grace_period` longer than `CEM_INGEST_SHUTDOWN_GRACE_S` (30).

## Task 4: App Service and docs

- `scripts/webjobs/build.sh` (or committed `App_Data/jobs/continuous/{cem-worker,cem-scheduler}/run.sh` with
  `settings.job`): WebJobs that find the deployed app through `APP_PATH` and call the run scripts; scheduler
  `"is_singleton": true`.
- `docs/deploy-azure-app-service.md`: app settings (including `SCM_DO_BUILD_DURING_DEPLOYMENT`, `CEM_*`, database
  TLS with `sslrootcert`), startup command, health check path, WebJobs, Always On, the extension steps before
  `cem db upgrade`, and a plain statement that these steps are untested.
- README (PostgreSQL 18, extensions, Docker quick start, link to the guide), `.env.example` comments, schema design
  and `cem-schema-view.html` (18 and the two extensions), pytest marker text in `pyproject.toml`.
  Leave historical "checked on PostgreSQL 17" records as they are.

## Verification (main session)

`make lint typecheck test`; `make test-integration CONTAINER=podman`; `make test-schema` against the compose database;
`podman compose --profile app up --build`, then both health routes, `pg_extension`, worker and scheduler logs, stop.
