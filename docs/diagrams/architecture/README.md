# Architecture diagrams

How CEM is put together and the two ways to run it. Drawn with
[Archify](https://github.com/tt-a1i/archify) from the code at commit `fd6a2b4` (main). They were drawn from
reading the code and configuration; the Azure one has **not** been checked against a live deployment.

The summary rollup, the read-only agent and OpenRouter in the system diagram, the `rollup` service in the local one and the Azure note below were added from the branch's code at `add89a5` and carry no source citations, because the pinned commit predates them; they were **not** re-checked against the branch's later commits (the rollup was reworked after `add89a5`) or run. The rest is as checked at `fd6a2b4`.

Arrows in these architecture diagrams point from the initiator of a call or connection, except the
numbered steps 1 to 3, which follow the data: the dlt feeds are first staged in `dlt_raw` (stage 1),
then read back and written to `landing` (stage 2, step 4). The
[ingestion data flow](../ingestion/README.md) arrows all show data direction.

For how the dlt feeds run, see [the ingestion diagrams](../ingestion/README.md). For the database
tables, see [the schema atlas](../../superpowers/specs/cem-schema-view.html).

Each diagram has a static `.svg`, an interactive `.html` (GitHub does not run HTML: download it and
open it in a browser) and its editable `.archify.json` source. To re-render:

```
node <archify>/bin/archify.mjs finalize architecture <file>.archify.json <file>.html --repo-root . --json
node <archify>/bin/export-svg.mjs <file>.html <new-file>.svg light
```

## System overview

[![System overview](system.svg)](system.svg)

- Steps 1 to 4 are the dlt feeds' path: extract, stage, read back, land.
- The API connects as its own least-privilege database role; the CLI, scheduler and worker use the owner role. The API, CLI and scheduler queue jobs; `cem ingest run` runs a loader itself, delta feeds only (dashed CLI arrows; the dashed Cube arrow means not yet run).
- The dlt feeds' records reach `landing` only, so Cube's business cubes (tickets, alerts, contracts, overage) get none of them (feed health does cover them).
- The rollup (`cem summary rollup`, the compose `rollup` service) reads core views and `summary.rebuild_queue` and writes the daily `summary` tables; a queue row naming an identity rebuilds only that identity, oldest first within a per-pass budget (a day many identities want is built whole), and Cube reads only complete days.
- The API's read routes include a customer's `tickets`, `contracts` and `offboarding-gaps` and `offboarding/due` (see the API node's explanation).
- The read-only agent (`POST /api/v1/agent/ask`, `cem agent ask`) calls OpenRouter with two tools: the records read API for records and Cube REST for totals. It answers as A2UI components and writes nothing.
- No Cube server has compiled or queried the models, so the agent's Cube calls and `cube/examples` are untested against a live Cube.

[Interactive HTML](system.html) · [Source](system.archify.json)

## Azure App Service

The deployment. Steps: [deploy guide](../../deploy-azure-app-service.md).

[![Azure App Service](azure.svg)](azure.svg)

- The deploy guide runs only the worker and scheduler as WebJobs: the rollup is not deployed there (run `cem summary rollup` yourself), and the guide treats the OpenRouter settings as unused (the agent lives in the API and needs them), so neither is drawn.
- Not run on a live subscription; the riskiest point is whether a WebJob sees the built app, its packages and settings.
- Allow-list `pg_trgm` and `btree_gist` before the first migration; `timescaledb`, `vector` and `age` are optional: allow-list them, preload `timescaledb` (and `age`, if wanted) and restart only right before `cem db extensions enable`.
- After the migrations, `cem db api-role grant` sets up the API's role (`CEM_API_DATABASE_URL`); the WebJobs and migrations keep the owner's `CEM_DATABASE_URL`. Outside dev the API will not start without it.
- The build installs only `uv.lock`: pick a dlt destination whose driver is already installed (e.g. `sqlalchemy` over `psycopg`, unverified). Destination and source settings come from app settings (not verified on Azure).

[Interactive HTML](azure.html) · [Source](azure.archify.json)

## Local stack

`docker compose --profile app up --build`. Not used for deployment.

[![Local stack](local.svg)](local.svg)

- The dlt feeds need `.env.ingest` (optional, read by the worker only; copy `.env.ingest.example`) and [registered feeds](../../ingestion-dlt.md#register-the-source-systems-and-feeds); without the file they fail.
- Dashed arrows are optional: they work only when that file is filled in.
- Ports listen on loopback only.
- The api runs as the owner role here (dev); a least-privilege API role is optional.
- `rollup` runs `scripts/run/rollup.sh` (the daily summary loop) beside the worker and scheduler; the agent runs inside the API and is not configured in this stack (`POST /agent/ask` answers 503), so it is not a separate service.

[Interactive HTML](local.html) · [Source](local.archify.json)
