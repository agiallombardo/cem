# dlt-staged loaders Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:subagent-driven-development.

**Goal:** dlt extracts Salesforce accounts and ServiceNow incidents into staging; a loader on `main`'s contract pages over the staged load; Cube moves onto `main`.

**Spec:** `docs/superpowers/specs/2026-12-17-dlt-staged-loader-design.md`

**Old code to port:** branch `claude/dlt-ingestion-migration-e9d2d7` (read with `git show <branch>:<path>`). Never check that branch out.

## Global Constraints

- No destination or database type named in code. dlt resolves the destination from its own config.
- `dlt==1.33.0`. No duckdb, no destination extras, no Postgres install.
- Allow-list stripping happens during extraction, before anything is staged.
- Reject reasons and error messages never quote source values.
- The loader opens no connection to the CEM database. No change to runner, schema or HTTP API.
- `dlt` is imported lazily (inside functions) so `load_sources()` stays cheap.
- ruff and mypy (strict) clean for `src`; existing unit tests keep passing.
- Tests needing a real destination or database skip unless configured by environment.

## Review Focus

- Staged load missing or emptied on resume: run fails; it is never read as "last page".
- Extract returns nothing for a full_compare feed: run fails; nothing is swept.
- One bad row (bad Salesforce id, bad timestamp): that row is rejected, the run continues.
- Source changes while paging: the job keeps reading its own load id.
- Cursor never moves backwards and never past the extraction start time.

### Task 1: extraction package

**Files:** create `src/cem/ingestion/extract/{__init__,feeds,transform,http,salesforce,servicenow,staging}.py`; modify `pyproject.toml` (dependency `dlt==1.33.0`); tests `tests/unit/extract/`.

**Produces:**
```python
@dataclass(frozen=True)
class FeedConfig:  # feeds.py; constants SALESFORCE_ACCOUNT, SERVICENOW_TICKET (no YAML)
    source: str; entity: str; key_field: str; updated_at_field: str
    allow: tuple[str, ...]; column_types: Mapping[str, str]
    sf_id_fields: tuple[str, ...]; local_time_fields: Mapping[str, str]

REJECT_COLUMN = "reject_reason"

@dataclass(frozen=True)
class Extracted: load_id: str | None; rows: int   # load_id None iff rows == 0

class Staging(Protocol):
    def extract(self, cfg: FeedConfig, since: datetime | None) -> Extracted: ...
    def read(self, cfg: FeedConfig, load_id: str, after_seq: int | None, limit: int) -> list[dict[str, Any]]: ...
    # dicts: every cfg.allow field, REJECT_COLUMN, "row_seq"; ordered by "row_seq" (1..rows, the
    # order the source yielded them), rows after after_seq

class DltStaging(Staging): ...
```

**Behaviour:**
- Port `transform.py`, `sources/{salesforce,servicenow,_http}.py` and their tests with the same checks (https/same-host, keyset paging, truncation check, page caps, secrets from dlt config only).
- A row that `strip` cannot process becomes a staged row with a fixed, value-free `reject_reason`, carrying `source_key` only when the key itself is valid. It never fails the extract.
- Port `staging.py`'s source/resource settings (append, `max_table_nesting=0`, frozen columns and types, a column hint for every field including `reject_reason`, delete completed load files). No dlt incremental, no promote log.
- Each `extract` uses a fresh temporary `pipelines_dir`, removed afterwards; dataset name `dlt_raw`, one table per feed.
- `read` uses the dlt dataset API (`where`, `order_by`, `limit`), and must work from a new process with an empty working directory. Confirm both points against the installed dlt source and cite the lines in the report.
- After a successful extract, best-effort delete of this feed's rows with `_dlt_load_id` older than 7 days through `pipeline.sql_client()`; a failure is logged, never raised.
- Errors raised for bad configuration carry `retryable = False` and `safe_to_store = True` (see `LoaderConfigError`).
- A round-trip test (extract, then read from a second instance) skips unless a dlt destination is configured in the environment.

### Task 2: StagedLoader and the two feeds

**Files:** create `src/cem/ingestion/staged.py`, `src/cem/ingestion/sources/{salesforce_account,servicenow_ticket}.py`, `docs/ingestion-dlt.md` (configuration, and SQL to register `core.source_system` and `landing.feed` rows with `lands_in = 'landing'`); tests `tests/unit/test_staged_loader.py`.

**Consumes:** Task 1 interfaces.

**Produces:** `class StagedLoader(Loader)` with class vars `feed: FeedConfig`, `staging_factory: Callable[[], Staging]`, `page_size: int = 500`, `overlap = timedelta(minutes=5)`.

**Behaviour:**
- First page (`page_token is None`): `since` = `ctx.watermark` minus `overlap` (None when no watermark or `full_compare`); run `extract` with `asyncio.to_thread`. `rows == 0`: delta returns an empty last page; `full_compare` raises.
- `ctx.job_kind` backfill (window set): raise a non-retryable error.
- Page: read `page_size + 1` rows; a next token exists only if the extra row came back. Token `"<load_id>|<extract start ISO>|<last row_seq>|<rows extracted>"`. Zero rows read (first or later page) after a non-empty extract: raise "staged load is gone", non-retryable. Each page's `row_seq` values must be exactly after+1, after+2, ... (after = 0 on the first page) and the last page must end at the extracted count; otherwise raise "staged load is incomplete", non-retryable.
- Record: `source_key` = key field; `payload` = the allow fields, datetimes as UTC ISO-8601 (a naive value from a destination is UTC); `source_updated_at` = the updated-at field.
- Row with `reject_reason`, or without a key: `SourceReject`.
- Watermark: ISO UTC max of `ctx.watermark`, `ctx.progress_watermark` and the page's `source_updated_at` values that are not after the extract start.
- Salesforce account `load_kind = "full_compare"`; ServiceNow ticket `"delta"`. Both `@register`.
- A malformed token raises non-retryably.

Tests use a fake `Staging` and cover every bullet and every Review Focus line, plus one run through `run_loader` with `main`'s existing fake store if one exists in `tests/unit`.

### Task 3: Cube, diagrams, docs

**Files:** move `cube/` from the old branch; point `cube/tests/model_sql.py` at `migrations/sql/0001..0008`; add test-only dependencies to the `dev` group; create `docs/diagrams/ingestion/` (archify: data flow, and run sequence including resume) with a README.

**Behaviour:**
- Recheck every table, column and grant in `cube/model` and `cube/README.md` against `main`'s migrations; fix mismatches.
- `cube/tests` pass (DB tests skip) with no import of the old `cem_ingest` package.
- `cube/README.md` and the diagrams state that these two feeds land in `landing` only, so Cube shows no data for them yet.
