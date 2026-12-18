# dlt-staged loaders for CEM ingestion

Status: awaiting approval. Nothing is built.

## Intent

Use [dlt](https://github.com/dlt-hub/dlt) to ingest from source systems, and
[Cube](https://github.com/cube-js/cube) as the semantic layer, inside the existing
service on `main`. `main`'s ingestion engine stays: jobs, leases, checkpoints, change
detection, rejects, full compare and the pooler rules.

## Goals

- dlt extracts from Salesforce (accounts) and ServiceNow (incidents) into a staging area.
- A loader on `main`'s `Loader` contract pages over what dlt staged.
- No destination is named in code. The staging destination comes from dlt's own config.
- The Cube models from the earlier branch move onto `main`.

## Non-goals

- Moving landed records into core tables. `main` has no such step today (see "What this
  does not give you").
- The automation-alerts source. Its API is unknown; the earlier stub is dropped.
- Backfill jobs for these two feeds. A first delta run with no cursor reads everything.
- Replacing `main`'s runner, scheduler or queue, or changing the database schema or HTTP API.

## Constraints

- No Postgres install and no spike (owner decision, 2026-12-17).
- Loaders strip to an allow-list. Here that happens during extraction, so free text and
  personal data never reach staging either.
- The staging destination must be durable and visible to every worker, because a job can
  resume in another process.
- Pooler rules on `main` are unchanged: the loader opens no connection to the CEM database.

## Approaches

| Approach | Trade-off |
|---|---|
| dlt inside each page fetch | Small, but dlt is only an HTTP helper |
| dlt replaces the runner | Loses checkpoints, leases and full compare; high risk |
| No dlt; port the sources to `main` | Lowest risk; drops the dlt requirement |
| **dlt stages, `main` loads (chosen)** | dlt does the ingestion and the runner is untouched; data is held twice |

## Design

```
job -> runner -> StagedLoader.fetch_page
                   first page : dlt extract (strip) -> staging, returns a load id
                   every page : read the next rows of that load id
         runner <- Page(records, token, watermark, rejects)
         runner -> landing tables, checkpoint, cursor (as today)
```

**Extraction runs on the first page.** No separate command or schedule is needed, and
`main`'s cursor is the only cursor: the loader passes it to the dlt source as the "since"
value and dlt incremental state is not used. This is my call; the alternative was a
separate `extract` command with its own schedule and a second cursor.

**Files**

- `src/cem/ingestion/extract/`: the two dlt sources, the allow-lists and field rules, and
  the staging run and read-back. Ported from the earlier branch.
- `src/cem/ingestion/staged.py`: `StagedLoader(Loader)`, shared by both feeds.
- `src/cem/ingestion/sources/salesforce_account.py`, `servicenow_ticket.py`: register
  the two loaders.
- `cube/`: moved over unchanged.
- `pyproject.toml`: add `dlt==1.33.0`. Destination extras are installed by the deployer.

**Loader behaviour**

- Page token: `<load_id>|<extract start>|<last row_seq>|<row count>`. `row_seq` numbers
  staged rows in source order, so a later version of a key applies last, and a missing or
  duplicated row fails the run. A resumed job reads the same staged load and
  does not extract again.
- Watermark: the highest `source_updated_at` seen, never lower than the starting cursor.
  Delta extraction re-reads a 5-minute overlap; unchanged rows are dropped by hash.
- `salesforce/account` is `full_compare`: every run lists all accounts, so deletions are
  detected. An extract that returns nothing fails the run; it never means "delete all".
- `servicenow/ticket` is `delta`. Deletions in ServiceNow are not detected.
- A row that cannot become a record goes to `Page.rejects` with a value-free reason.
- The staged load named in a token is missing: the run fails. The cursor has not moved, so
  a new job reads the same data.
- Each extraction uses its own temporary dlt working directory, so two jobs never share
  dlt state.
- dlt is synchronous, so it runs in a thread and the lease heartbeat keeps going.

**Both feeds are registered with `lands_in = 'landing'`.** The `landing.feed` and
`core.source_system` rows are documented as SQL to run once, not added as a migration.

**Credentials and settings** for the sources and the destination come from dlt's config
and environment variables, never from code.

## Costs and risks

- Data is stored twice. Staged loads older than 7 days are deleted through dlt's SQL
  client; a non-SQL destination needs its own lifecycle rule.
- `main`'s per-source rate and size limits do not apply to dlt's requests. The sources
  keep their own page caps and timeouts.
- A pause or cancel waits until a running extraction finishes.
- Reading a staged load back through dlt's dataset API in pages is **unproven**. The
  builder confirms it against the installed dlt 1.33.0 source.

## What gets verified, and what does not

Verified: unit tests for the loader, token, watermark and field stripping with a fake
staging reader and fake source servers; the existing unit tests on `main`; ruff and mypy;
Cube's static model checks.

**Not verified:** any run against Postgres or a real dlt destination, so resume after a
crash, full-compare deletion and rejects are reasoned from the code only. Cube has never
loaded the models. No live Salesforce or ServiceNow call.

## What this does not give you

`main` stores landed records and stops there. Core and summary tables are not filled from
these two feeds, so Cube shows no data for them until a landing-to-core step exists. That
is a separate design; the earlier branch's mapping code is kept for it.

## Delivery

New branch from `origin/main`. The earlier branch is kept and not pushed. Cold review,
push and pull request follow as you asked. I will check with you again before merging,
because this code will not have run against a database.

## Left to the builder

Internal names, module split inside `extract/`, page size handling within `main`'s
`ingest_batch_size`, and test layout.
