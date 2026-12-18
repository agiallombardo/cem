# Deploying CEM to Azure App Service (built-in Python)

**None of these steps has been run against a live Azure subscription.** The scripts were run locally
only. Treat every Azure behaviour described here as untested until you have checked it.

App Service runs the source on its built-in Python runtime. The `Dockerfile` and `docker-compose.yml`
in this repository are for local use and are not deployed.

## What you need

- A Linux App Service on **Python 3.12**, plan **Basic or higher** (Always On).
- Azure Database for PostgreSQL flexible server, **version 18**.

## 1. Database extensions, before `cem db upgrade`

Migration `0009` creates `timescaledb`, `vector` and `age`. Migration `0001` creates `pg_trgm` and
`btree_gist`. The server must allow all of them first.

1. Server parameter `azure.extensions`: add `AGE`, `BTREE_GIST`, `PG_TRGM`, `TIMESCALEDB` and `VECTOR`.
   Keep what is already listed.

Do not add anything to `shared_preload_libraries` yet: that and its restart belong to the upgrade to `0009`
(step 5).

The versions are Azure's, not those of the local image (which builds Apache AGE 1.8.0; Azure lists
1.8.1 for PostgreSQL 18).

**Optional: `pg_diskann`** (a vector index type, Azure only). Add `PG_DISKANN` to `azure.extensions` and run
`CREATE EXTENSION IF NOT EXISTS pg_diskann CASCADE;`. No migration creates it, nothing in CEM uses it,
and the local image does not have it.

## 2. App settings

| Setting | Value |
|---|---|
| `SCM_DO_BUILD_DURING_DEPLOYMENT` | `true`: App Service installs the dependencies. |
| `CEM_ENVIRONMENT` | `prod` (or `staging`). Anything but `dev` demands database TLS and real API keys. |
| `CEM_DATABASE_URL` | `postgresql+psycopg://<user>:<password>@<server>.postgres.database.azure.com:6432/<db>?sslmode=verify-full&sslrootcert=<CA file>` |
| `CEM_API_KEYS` | `name:scope:secret` entries, see README "Authentication". |
| `CEM_OPENROUTER_API_KEY`, `CEM_OPENROUTER_CHAT_MODEL`, `CEM_OPENROUTER_EMBEDDING_MODEL` | Optional. Nothing in CEM calls OpenRouter yet; leave them unset until something does. |

- Port 6432 is the server's transaction-mode pooler (enable it first). Percent-encode special characters in
  the user and password.
- Keep the password and the API keys out of the repository (app settings, or Key Vault references).
- **`sslrootcert`** is required. Give the path of a CA bundle that holds the root certificates Azure
  publishes for PostgreSQL flexible server, for example a file you upload under `/home/site/certs/`
  (`/home` persists across restarts). `sslrootcert=system` is for `verify-full` only and was not checked
  with the Linux `psycopg[binary]` wheel (README "Transport security").
- The other `CEM_*` settings have defaults (`.env.example`).

## 3. Deploy the code

Deploy the repository source by zip deploy or `az webapp up`. Do not set up source control for the app (for
example GitHub Actions through Deployment Center): Microsoft documents that a WebJob can then no longer be
added in the portal, which step 6 does. `pyproject.toml` and
`uv.lock` must be deployed and there must be **no `requirements.txt`**, so that the build installs from
`uv.lock`. Deploy `alembic.ini`, `migrations/`, `src/` and `scripts/`. Do not deploy `.env`.

## 4. Startup command and health check

- Startup command: `scripts/run/api.sh`. If the start fails with "permission denied" (a deployment can
  drop the executable bit), use `sh scripts/run/api.sh`.
- The script listens on `PORT` (default 8000) on all interfaces. App Service terminates TLS in front of it;
  turn on **HTTPS Only**.
- Health check path: `/api/v1/health/ready`.
- Turn on **Always On**.

## 5. Migrations

A deliberate step, never run at app start. From a machine that reaches the database, or from the app's SSH
console, with the same `CEM_*` settings, from the source directory.

Back up (or note a point-in-time-restore point) first: migrations are forward-fix only. Name the target
revision, never a bare `cem db upgrade`, and follow README "Deploying migrations" for each one in order.

In the SSH console, go to the source and activate the environment the build made first (with a build during
deployment the source is in `$APP_PATH`, not in `/home/site/wwwroot`, and the packages are in `antenv`; not
tried on Azure):

```
cd "$APP_PATH"
. antenv/bin/activate
PYTHONPATH=src python -m cem db upgrade 0006   # new, empty database: 0001 to 0006
PYTHONPATH=src python -m cem db upgrade 0007   # its runbook: code first
PYTHONPATH=src python -m cem db upgrade 0008   # its runbook
```

Then `0009`, which creates `timescaledb`, `vector` and `age`. Right before it:

1. Server parameter `shared_preload_libraries`: add `timescaledb` and `age`. Keep what is already listed.
2. **Restart the server.**

**Do the restart and the upgrade to `0009` together.** While `age` is preloaded, a database without the
extension refuses `TRUNCATE` with `schema "ag_catalog" does not exist` (seen locally with AGE 1.8.0, not tried
on Azure). That covers this database until `0009`, and any other database on the same server that lacks it.

```
PYTHONPATH=src python -m cem db upgrade 0009   # the extensions of section 1
```

If `azure.extensions` (section 1) or the preload is missing, `cem db upgrade` fails at `0009` and creates none of
the three extensions; the migrations before it stay applied. Fix the setting and run it again.

If `timescaledb` is not preloaded, a local server ends the connection, so the CLI prints
`error: database_unavailable: OperationalError` (exit 3); the server log says `extension "timescaledb" must be
preloaded`. Retrying does not help: fix the setting.

## 6. Worker and scheduler: two continuous WebJobs

```
scripts/webjobs/build.sh        # writes dist/webjobs/cem-worker.zip and cem-scheduler.zip
```

Add each zip in the portal as a WebJob of type **Continuous**, named `cem-worker` and `cem-scheduler`. In the
dialog, set **Scale** to **Single Instance** for `cem-scheduler` and **Multi Instance** for `cem-worker`, matching
`is_singleton` below (which of the two wins if they differ is not documented). Each
holds a `run.sh` and a `settings.job`:

- the scheduler is a singleton (one instance); the worker runs on every instance. With more than one
  instance, the source rate limits are per process (README "Bundling and per-source limits");
- `stopping_wait_time` is 60 seconds, longer than `CEM_INGEST_SHUTDOWN_GRACE_S` (30).

`run.sh` finds the deployed app through the `APP_PATH` variable, puts `$APP_PATH/antenv` (or
`$APP_PATH/.venv`) first on `PATH` if present, and runs `scripts/run/worker.sh` or `scheduler.sh`.

To stop a WebJob, App Service creates the file named by `WEBJOBS_SHUTDOWN_FILE`, waits `stopping_wait_time` and
then kills the job. CEM stops on `SIGTERM`, so `run.sh` watches for that file and sends the signal. If CEM is
still running 55 seconds later, `run.sh` kills it. This was run locally with a stand-in file, not on Azure.

**The riskiest untested point.** With a build during deployment the app is served from a temporary
directory, so it is not established that a WebJob sees that directory, the installed packages or the app
settings. After deploying, open each WebJob's log and check that it started and stays running. Also check:

- `APP_PATH is not set`, or `No module named ...`: the assumption above does not hold on your app;
- whether uploaded WebJobs survive the next code deployment;
- whether a stop or restart lets the worker finish (the shutdown file and the wait above).

## Sources

- <https://learn.microsoft.com/en-us/azure/app-service/configure-language-python>
- <https://learn.microsoft.com/en-us/azure/app-service/webjobs-create>
- <https://learn.microsoft.com/en-us/azure/postgresql/extensions/concepts-extensions-versions>
- <https://learn.microsoft.com/en-us/azure/postgresql/extensions/concepts-extensions-considerations>
