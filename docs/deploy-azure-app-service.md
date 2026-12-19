# Deploying CEM to Azure App Service (built-in Python)

**None of these steps has been run against a live Azure subscription.** The scripts were run locally
only. Treat every Azure behaviour described here as untested until you have checked it.

App Service runs the source on its built-in Python runtime. The `Dockerfile` and `docker-compose.yml`
in this repository are for local use and are not deployed.

## What you need

- A Linux App Service on **Python 3.12**, plan **Basic or higher** (Always On).
- Azure Database for PostgreSQL flexible server, **version 18**.

## 1. Database extensions: two required, three optional

The baseline migration creates `pg_trgm` and `btree_gist` (contrib modules). They are all the hub needs: it runs on a
stock PostgreSQL 18. `timescaledb`, `vector` and `age` are **optional** and nothing in the schema uses them yet; enable
them only if you want them (section 5).

1. Server parameter `azure.extensions`: add `BTREE_GIST` and `PG_TRGM` (required, before `cem db upgrade`). To use the
   optional ones also add `AGE`, `TIMESCALEDB` and `VECTOR`. Keep what is already listed.

Do not add anything to `shared_preload_libraries` for the required ones. The optional ones need it only as section 5 says.

The versions are Azure's, not those of the local image (which builds Apache AGE 1.8.0; Azure lists
1.8.1 for PostgreSQL 18).

**Optional: `pg_diskann`** (a vector index type, Azure only). Add `PG_DISKANN` to `azure.extensions` and run
`CREATE EXTENSION IF NOT EXISTS pg_diskann CASCADE;`. Nothing in CEM creates it or uses it,
and the local image does not have it.

## 2. App settings

| Setting | Value |
|---|---|
| `SCM_DO_BUILD_DURING_DEPLOYMENT` | `true`: App Service installs the dependencies. |
| `CEM_ENVIRONMENT` | `prod` (or `staging`). Anything but `dev` demands database TLS and real API keys. |
| `CEM_DATABASE_URL` | `postgresql+psycopg://<user>:<password>@<server>.postgres.database.azure.com:6432/<db>?sslmode=verify-full&sslrootcert=<CA file>` |
| `CEM_API_DATABASE_URL` | The same form as `CEM_DATABASE_URL`, with the least-privilege API role (step 5, "The API role"). Only the API connects with it, but WebJobs share the App Service settings and every process validates it when set, so a malformed value stops the worker and scheduler too (fail loudly). The WebJobs and the migrations keep the owner's `CEM_DATABASE_URL`. Outside `dev` the API refuses to start (exit 2) without it, or with a URL naming the same user, host, port and database as `CEM_DATABASE_URL`, unless `CEM_API_DATABASE_URL_FALLBACK=allow` (then it runs as the owner and logs `api_db_url_fallback`). Before serving, the API also checks the role it actually connects as, with the URL as given (owner of the database, a CEM schema or a relation in one; superuser, BYPASSRLS or REPLICATION; member of such a role, of the owner roles or of `pg_write_all_data`, `pg_read_all_data`, `pg_maintain`, `pg_execute_server_program`, `pg_read_server_files` or `pg_write_server_files`) and applies the same rule (exit 2). The check is bounded by about 10 s overall (DNS, connect and queries; 5 s per statement, set with `SET LOCAL`, which a transaction pooler allows). If the database cannot be reached, a connect-time failure such as a wrong password included, the check is skipped and repeats on the pool's connections (an owner-like role then fails every connection; until it connects, requests get 503). Only an error after connecting, other than connection, resource or operator-intervention classes, is refused. |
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

Back up (or note a point-in-time-restore point) first: migrations are forward-fix only. Follow README "Deploying
migrations".

In the SSH console, go to the source and activate the environment the build made first (with a build during
deployment the source is in `$APP_PATH`, not in `/home/site/wwwroot`, and the packages are in `antenv`; not
tried on Azure):

```
cd "$APP_PATH"
. antenv/bin/activate
PYTHONPATH=src python -m cem db upgrade   # b0001 the baseline, b0002 the review fixes, b0003 the ticket backlog trigger
```

**Optional extensions.** Only if you want `timescaledb`, `vector` and `age` (nothing needs them today). Right before:

1. Server parameter `azure.extensions` lists them (section 1).
2. Server parameter `shared_preload_libraries`: add `timescaledb` (required for it) and, if you want it preloaded,
   `age`. Keep what is already listed.
3. **Restart the server.**

```
PYTHONPATH=src python -m cem db extensions enable   # all three; or name them: ... enable vector age
```

It is not a migration: the schema version does not change, a second run changes nothing, and a hub that never runs it
is not behind. It is one transaction. If the server lacks one, the command exits 2 and names what is missing, for
example `error: extension_unavailable: timescaledb: not in shared_preload_libraries (add it to the server setting and
restart the server)` or `vector: not available on this server (...add 'vector' to the azure.extensions server
parameter)`; nothing is created. Fix the setting and run it again.

**If you preload `age`, enable it in the same window as the restart.** While `age` is preloaded, a database without
the extension refuses `TRUNCATE` with `schema "ag_catalog" does not exist` (seen locally with AGE 1.8.0, not tried on
Azure). That covers this database until the command ran, and any other database on the same server that lacks it.

**The API role.** The API does not run as the schema owner. Once, as the server administrator, create a login role for
it (this is not part of CEM: choose the password, and keep it in app settings or Key Vault):

```
CREATE ROLE cem_api LOGIN PASSWORD '<password>';
```

After the migrations, with the owner's `CEM_DATABASE_URL`, grant it what the routes use and nothing else (it can be repeated; it
converges: it first revokes everything the owner granted the role in `core`, `landing`, `fin` and `summary`, so privileges the
owner added by hand are removed. `--print` shows the SQL instead of running it, for an administrator to review or run):

```
PYTHONPATH=src python -m cem db api-role grant cem_api
```

Then set `CEM_API_DATABASE_URL` to that role (README "Database roles" lists every privilege). Run the
grant again after an upgrade that changes the API's tables. The role needs to be able to connect to the database (Azure
grants `CONNECT` to `PUBLIC` unless you revoked it).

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
