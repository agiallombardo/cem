# Core records (part 1 of 3) Implementation Plan

> **Superseded (2026-12-18): do not execute.** The design it implements was rewritten for CEM as a framework. A new plan follows its approval.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Landed Salesforce accounts, ServiceNow companies and ServiceNow tickets become `core.source_identity` and `core.ticket` rows, kept current by a timed pass in the worker.

**Architecture:** A new `cem.derive` package compares `landing.source_record_current` hashes with what it last derived (`core.derived_record`) and applies each changed record inside a savepoint. A new `servicenow/company` feed supplies company names and Salesforce references. Loading is unchanged.

**Tech Stack:** Python 3.12, SQLAlchemy async `text()` SQL, Alembic raw SQL files, Typer, dlt (company feed only), pytest.

**Spec:** `docs/superpowers/specs/2026-12-18-core-derivation-and-customers-design.md`

## Global Constraints

- Every transaction goes through `cem.db.transaction.transaction(engine, actor)`; the pass uses actor `system/derive`.
- No advisory locks and no session-level `SET` (transaction-mode pooler).
- Errors, logs and reject reasons never quote a source value.
- Feeds carry no free text and no personal data.
- Migrations are forward-fix only, one `.sql` file executed in the Alembic transaction; no grants in migrations (README documents them).
- `CEM_DERIVE_INTERVAL_S` default 60, 0 turns the pass off.
- The repository is public: no real hostnames, IDs or names in files.
- Gates for every task: `make lint typecheck test` all pass.
- Database behaviour is covered by tests marked `integration`. There is no Postgres on this machine: write them, confirm they collect and skip, and report them as not run.

## Review Focus

1. A landed payload that is gone (partition detached or dropped): skip the key, store no hash, do not loop on it.
2. A first run over a very large ticket table: bounded batches, keyset order, stop honoured between batches.
3. A record deleted at the source and later restored: `source_deleted_at` is set, then cleared.
4. A `code_map` row added after tickets were derived: they are re-mapped without a source pull.
5. One record with an unusable value (bad timestamp, NUL, refused constraint): only that record is rejected; the batch commits.

---

### Task 1: Migration 0010

**Files:**
- Create: `migrations/sql/0010_derive.sql`, `migrations/versions/0010_derive.py`
- Modify: `tests/unit/test_migrations.py` (the 0009 "only head" assertion moves to 0010), `README.md` (grants), `docs/superpowers/specs/cem-schema-view.html`

**Interfaces:**
- Produces:
  - `core.derive_state(step text PRIMARY KEY, last_success_at timestamptz, last_error text, last_error_at timestamptz, dirty_from date)`
  - `core.derived_record(source_system_id smallint NOT NULL REFERENCES core.source_system, entity text NOT NULL, source_key text NOT NULL, payload_hash bytea, derived_at timestamptz NOT NULL DEFAULT now(), created_customer_id bigint REFERENCES core.customer, PRIMARY KEY (source_system_id, entity, source_key))`

`payload_hash` is nullable so a rerun can clear it and keep `created_customer_id` (used in part 3).

- [ ] **Step 1: Write the failing test** in `tests/unit/test_migrations.py`, modelled on the 0009 test: `(mod.revision, mod.down_revision) == ("0010", "0009")`, `script.get_heads() == ["0010"]`, one `execute` call, the SQL creates exactly `core.derive_state` and `core.derived_record`, no `BEGIN`/`COMMIT`, no session state, `downgrade()` raises `NotImplementedError` matching "forward-fix only". Drop the head assertion from the 0009 test.
- [ ] **Step 2:** `uv run pytest tests/unit/test_migrations.py -q` → the new test fails (no file).
- [ ] **Step 3: Write the SQL and the version file.** Version file copies `0009_extensions.py`. Give both tables the `core.require_utc_session` statement triggers the same way `0002_ingest_control.sql` does for its new tables. Check `tests/integration/rev10_catalog.py` and `test_extensions_db.py` for table lists that must now include these two.
- [ ] **Step 4:** In README add the grants the worker role needs: `SELECT, INSERT, UPDATE` on both tables; `SELECT` on `landing.feed`, `landing.source_record`, `landing.source_record_current`, `core.source_system`, `core.code_map`; `SELECT, INSERT, UPDATE` on `core.source_identity`, `core.ticket`; `SELECT, INSERT, UPDATE, DELETE` on `core.identity_xref`; `SELECT, INSERT, UPDATE` on `landing.rejected_row`; `INSERT` on `core.audit_log`; `SELECT, INSERT` on `summary.rebuild_queue`. Add the two tables to the atlas.
- [ ] **Step 5:** Gates, then commit `feat(db): migration 0010 for derive state`.

### Task 2: Change detection and the pass runner

**Files:**
- Create: `src/cem/derive/__init__.py`, `src/cem/derive/changes.py`, `src/cem/derive/runner.py`
- Modify: `src/cem/config.py`
- Test: `tests/unit/test_derive_runner.py`, `tests/integration/test_derive_db.py`

**Interfaces:**
- Consumes: Task 1 tables.
- Produces (settings): `derive_interval_s: float = Field(60.0, ge=0)`, `derive_batch_size: int = Field(500, ge=1, le=10_000)`.
- Produces (`changes.py`):
  - `@dataclass(frozen=True) Change(source_key: str, payload_hash: bytes, is_deleted: bool)`
  - `@dataclass(frozen=True) Landed(payload: dict[str, Any], source_updated_at: datetime | None, first_received_at: datetime)`
  - `async changed_keys(conn, ssid: int, entity: str, after: str | None, limit: int, map_changed_at: datetime | None) -> list[Change]`
  - `async fetch_records(conn, ssid: int, entity: str, changes: Sequence[Change]) -> dict[str, Landed]` (live changes only)
  - `async mark_derived(conn, ssid, entity, change: Change) -> None`
  - `async reject(conn, ssid, entity, key: str, reason: str) -> None` and `async resolve_rejects(conn, ssid, entity, key: str) -> None`
- Produces (`runner.py`):
  - `@dataclass(frozen=True) Step(name: str, source: str, entity: str, apply: Apply, prepare: Prepare | None = None, finish: Finish | None = None)` where `Prepare = Callable[[AsyncConnection, int], Awaitable[StepContext]]`, `Apply = Callable[[AsyncConnection, StepContext, Change, Landed | None], Awaitable[None]]`, `Finish = Callable[[AsyncConnection, StepContext], Awaitable[None]]`
  - `@dataclass(frozen=True) StepContext(source_system_id: int, record_url_template: str | None, map_changed_at: datetime | None = None, extra: Mapping[str, Any] = field(default_factory=dict))`
  - `@dataclass(frozen=True) StepResult(step: str, applied: int = 0, rejected: int = 0, skipped: str | None = None, error: str | None = None)`
  - `async run_pass(engine, settings, *, steps: Sequence[Step] = STEPS, stop: asyncio.Event | None = None) -> list[StepResult]`
  - `async derive_loop(engine, settings, stop: asyncio.Event) -> None`
  - `async rerun(engine, source: str, entity: str, actor: str) -> int`
  - `safe_error(exc: BaseException) -> str` — class name plus SQLSTATE and constraint name when present, never the message.

Rules `runner.py` implements:

- Ensure the step's `derive_state` row (`INSERT ... ON CONFLICT DO NOTHING`).
- Each batch is one transaction that starts with `SELECT step FROM core.derive_state WHERE step = :s FOR UPDATE SKIP LOCKED`; no row → `StepResult(skipped="locked")`.
- A source/entity with no `landing.feed` row → `skipped="not registered"`.
- Batches page by `source_key > after`; stop is checked between batches.
- Per record: `conn.begin_nested()`; apply; `resolve_rejects`; on `IntegrityError`, `DataError`, `ValueError` or a database error with SQLSTATE class `P0` (a trigger refusing the row) roll back the savepoint and `reject` with `derive: <safe_error>`. Then `mark_derived` in both cases. Any other exception fails the step.
- A live change with no `Landed` (payload gone): no apply, no mark.
- A failed step stores `safe_error` in `last_error`, logs `derive_step_failed`, and the next step still runs.

`changed_keys` joins `source_record_current c` to `derived_record d` and takes rows where `d` is missing, `d.payload_hash IS DISTINCT FROM c.payload_hash`, or `d.derived_at < map_changed_at`, ordered by `c.source_key`. `fetch_records` takes, per key, the newest `source_record` whose `payload_hash` and `is_deleted` match the change (a backfilled older version can be newer by `received_at`); `first_received_at` is `min(received_at)` for the key. `reject` uses `ON CONFLICT DO NOTHING`; `resolve_rejects` sets `resolved_at` only on open rows whose reason starts `derive:`.

- [ ] **Step 1: Write failing unit tests** (fake connection; monkeypatch the `changes` functions):

```python
async def test_refused_record_is_rejected_and_marked_and_the_next_one_applies(fake):
    # apply raises ValueError for "a", succeeds for "b"
    [result] = await run_pass(fake.engine, fake.settings, steps=[fake.step])
    assert (result.applied, result.rejected) == (1, 1)
    assert fake.marked == ["a", "b"]
    assert fake.rejects == [("a", "derive: ValueError")]

async def test_missing_payload_is_neither_applied_nor_marked(fake): ...
    # assert fake.applied == [] and fake.marked == [] and the loop terminates

async def test_failed_step_records_error_and_later_steps_run(fake): ...
    # assert results[0].error == "RuntimeError" and results[1].applied == 1

async def test_stop_between_batches_ends_the_step(fake): ...
    # batch size 1, three changes, stop set inside the first apply -> fake.applied == ["a"]

def test_safe_error_never_carries_the_message():
    assert safe_error(RuntimeError("secret-value")) == "RuntimeError"
```

- [ ] **Step 2:** `uv run pytest tests/unit/test_derive_runner.py -q` → fails (no module).
- [ ] **Step 3:** Implement to the interfaces above; `STEPS` is empty until Task 4.
- [ ] **Step 4:** Add integration tests: hash change is picked up once and not again; `rerun` clears hashes and keeps `created_customer_id`; a second connection holding the step row makes the step `skipped="locked"`.
- [ ] **Step 5:** Gates, then commit `feat(derive): change detection and pass runner`.

### Task 3: The `servicenow/company` feed

**Files:**
- Modify: `src/cem/ingestion/extract/feeds.py`, `extract/transform.py`, `extract/servicenow.py`, `extract/staging.py`, `extract/__init__.py`, `docs/ingestion-dlt.md`
- Create: `src/cem/ingestion/sources/servicenow_company.py`
- Test: `tests/unit/extract/test_transform.py`, `test_sources.py`, `test_staging.py`

**Interfaces:**
- Produces: `FeedConfig.optional_sf_id_fields: tuple[str, ...] = ()`; `SERVICENOW_COMPANY` (`entity="company"`, `key_field="source_key"`, allow `source_key, source_name, salesforce_account_id, source_updated_at`, `source_updated_at` a UTC timestamp, the rest text, `optional_sf_id_fields=("salesforce_account_id",)`); `servicenow_companies(cfg, since, *, session=None)`; `ServiceNowCompanyLoader` with `load_kind = "full_compare"`.

Fields: `sys_id`→`source_key`, `name`→`source_name`, `sys_updated_on`→`source_updated_at`, and the field named by `sources.servicenow.company_salesforce_id_field` (pattern `[a-z0-9_]+`, optional)→`salesforce_account_id`. Table `core_company`. Share the keyset paging with `servicenow_tickets`; do not copy it.

- [ ] **Step 1: Write failing tests:**

```python
@pytest.mark.parametrize("bad", ["not-an-id", "", 12345, "001" + "?" * 12])
def test_bad_optional_salesforce_id_is_dropped_and_the_company_loads(bad):
    row = to_row({"source_key": "c1", "source_name": "Example", "salesforce_account_id": bad},
                 SERVICENOW_COMPANY)
    assert row["salesforce_account_id"] is None
    assert REJECT_COLUMN not in row

def test_15_char_salesforce_id_becomes_18():
    row = to_row({"source_key": "c1", "salesforce_account_id": "001000000000001"}, SERVICENOW_COMPANY)
    assert row["salesforce_account_id"] == sf_id_15_to_18("001000000000001")
```

In `test_sources.py`, following the ticket tests: the request goes to `/api/now/table/core_company`; with the setting unset `sysparm_fields` is `sys_id,name,sys_updated_on`; with it set to `u_sfdc_id` that field is requested and emitted as `salesforce_account_id`; setting `"bad field"` raises `SourceConfigError`. In `test_staging.py`: a company load where every `salesforce_account_id` is null reads back with the column null.

- [ ] **Step 2:** `uv run pytest tests/unit/extract -q` → new tests fail.
- [ ] **Step 3:** Implement. Update any registry test that lists loaders.
- [ ] **Step 4:** In `docs/ingestion-dlt.md` add the feed to the table and the registration SQL (`('servicenow', 'company', 'ServiceNow companies (full compare)', interval '1 day', interval '2 days', interval '4 hours')`), the new setting, the index line, `cem ingest start servicenow company`, and that the user needs read access to `core_company`.
- [ ] **Step 5:** Gates, then commit `feat(ingestion): servicenow company feed`.

### Task 4: Accounts and companies steps

**Files:**
- Create: `src/cem/derive/identities.py`
- Modify: `src/cem/derive/runner.py` (`STEPS`)
- Test: `tests/unit/test_derive_identities.py`, `tests/integration/test_derive_db.py`

**Interfaces:**
- Consumes: Task 2 `Step`, `StepContext`, `Change`, `Landed`; Task 3 payload names.
- Produces: `ACCOUNTS: Step` (`"accounts"`, salesforce/account), `COMPANIES: Step` (`"companies"`, servicenow/company); `record_url(template: str | None, key: str) -> str | None`; `async ensure_identity(conn, ssid: int, kind: str, key: str, url: str | None) -> int` (creates a nameless identity if absent, returns its id; used by Task 5).

Behaviour: upsert on `(source_system_id, entity_kind, source_key)`, `entity_kind` `account` / `organization`; write `source_name`, `source_parent_key` (accounts), `source_url`, `source_updated_at`; clear `source_deleted_at`; bump `last_seen_at`. A deleted change only sets `source_deleted_at = now()` where it is NULL. A company with `salesforce_account_id` gets one `core.identity_xref` (evidence `field_reference`) to the `salesforce` source system; its other `field_reference` xrefs to that system are deleted; `manual` xrefs are never touched; an unchanged xref is not updated (updates are audited). `finish` for both steps fills `ref_identity_id` for unresolved xrefs whose account identity now exists (exact `source_key` match). No `salesforce` source system registered → no xref.

- [ ] **Step 1: Write failing tests:** unit `record_url("https://x.example/{key}", "a b") == "https://x.example/a%20b"` and `record_url(None, "k") is None`. Integration: account create/rename/delete/restore; company before account gives `ref_identity_id` NULL, filled after the accounts step; changing the company's Salesforce ID leaves exactly one `field_reference` xref; removing it leaves none and keeps a `manual` one.
- [ ] **Step 2:** run unit tests → fail.
- [ ] **Step 3:** Implement; `STEPS = (ACCOUNTS, COMPANIES)`.
- [ ] **Step 4:** Gates; integration tests collect and skip.
- [ ] **Step 5:** Commit `feat(derive): account and company identities`.

### Task 5: Tickets step

**Files:**
- Create: `src/cem/derive/mapping.py`, `src/cem/derive/tickets.py`
- Modify: `src/cem/derive/runner.py` (`STEPS`), `docs/ingestion-dlt.md` (code map section)
- Test: `tests/unit/test_derive_mapping.py`, `tests/integration/test_derive_db.py`

**Interfaces:**
- Consumes: `ensure_identity`, `record_url`, Task 2 types.
- Produces: `CodeMaps = Mapping[tuple[str, str], str]` keyed `(code_kind, source_value)`; `@dataclass(frozen=True) TicketFields` (the `core.ticket` columns written, `opened_at: datetime`, `opened_at_is_estimated: bool`); `map_ticket(payload: Mapping[str, Any], codes: CodeMaps, first_seen: datetime) -> TicketFields`; `TICKETS: Step`.

- [ ] **Step 1: Write failing tests:**

```python
SEEN = datetime(2026, 1, 2, tzinfo=UTC)

def test_unmapped_values_default():
    t = map_ticket({"source_status": "7", "source_class": "x"}, {}, SEEN)
    assert (t.norm_status, t.norm_severity, t.norm_priority, t.norm_class) == (
        "unknown", "unknown", "unknown", "other")
    assert (t.source_status, t.source_class) == ("7", "x")

def test_mapped_values():
    codes = {("status", "6"): "resolved", ("severity", "1"): "critical"}
    t = map_ticket({"source_status": "6", "source_severity": "1"}, codes, SEEN)
    assert (t.norm_status, t.norm_severity) == ("resolved", "critical")

def test_missing_opened_at_uses_first_seen_and_is_flagged():
    t = map_ticket({}, {}, SEEN)
    assert (t.opened_at, t.opened_at_is_estimated) == (SEEN, True)

def test_bad_timestamp_raises_without_quoting_it():
    with pytest.raises(ValueError) as exc:
        map_ticket({"resolved_at": "secret-value"}, {}, SEEN)
    assert "secret-value" not in str(exc.value)
```

- [ ] **Step 2:** `uv run pytest tests/unit/test_derive_mapping.py -q` → fails.
- [ ] **Step 3:** Implement. `prepare` loads the source's `code_map` rows for entity `ticket` and sets `map_changed_at = max(updated_at)`. `apply` calls `ensure_identity(..., "organization", source_company_key, None)` when the key is present, then upserts on `(source_system_id, source_key)` with `WHERE (...) IS DISTINCT FROM (...)` over the written columns. An estimated `opened_at` never replaces a stored one; a real one replaces an estimate. `origin`, `is_audit_mode`, parent and migration columns are never written. A deleted change only sets `source_deleted_at`. `STEPS = (ACCOUNTS, COMPANIES, TICKETS)`.
- [ ] **Step 4:** Integration tests: second pass with no change leaves `updated_at` as it was; new `code_map` row re-maps on the next pass; a payload violating a constraint produces one open `rejected_row` and the other ticket commits; a ticket before its company gets a nameless identity that the companies step later names; a ticket write queues rows in `summary.rebuild_queue`.
- [ ] **Step 5:** In `docs/ingestion-dlt.md` document that ticket codes must be mapped, with an example `INSERT INTO core.code_map` for one status, severity, priority and class value, stating the values are instance-specific.
- [ ] **Step 6:** Gates, then commit `feat(derive): tickets into core`.

### Task 6: CLI, worker and documentation

**Files:**
- Modify: `src/cem/cli.py`, `src/cem/ingestion/worker.py`, `docs/ingestion-dlt.md`, `README.md`, `.env.example` (if present)
- Test: `tests/unit/test_cli.py`, `tests/unit/test_worker.py`, `tests/unit/test_config.py`

**Interfaces:**
- Consumes: `run_pass`, `derive_loop`, `rerun`, `StepResult`.
- Produces: `cem derive run` (one line per step; exit `EXIT_FAILED` if any step has an error), `cem derive rerun <source> <entity>` (prints the number of keys cleared), `cem derive status` (step, last success, last error). `Worker.__init__(..., background: Callable[[asyncio.Event], Awaitable[None]] | None = None)`.

`Worker.run` starts `background(stop)` beside the slots when it is set and `once` is false, and cancels it with `cancel_and_wait` when the slots end. A background failure is logged and never stops the slots. `check_pool_size` needs one more connection when `background` is set. `cem ingest worker` passes `derive_loop` when `derive_interval_s > 0`. `derive_loop` runs a pass at once, then every interval until `stop`; a pass that raises is logged and retried.

- [ ] **Step 1: Write failing tests:** the three CLI commands with `run_pass`/`rerun` monkeypatched (exit codes and output); a worker test where `background` records that it started and was cancelled at stop; `once=True` never calls it; interval 0 passes `None`; `CEM_DERIVE_INTERVAL_S=-1` is rejected.
- [ ] **Step 2:** run them → fail.
- [ ] **Step 3:** Implement, following the existing command and logging conventions (`tests/unit/test_log_canary.py` must stay green).
- [ ] **Step 4:** Document the pass, the three commands, both settings, and that after the first run a quiet pass still compares every landed key once per step.
- [ ] **Step 5:** Gates, then commit `feat(derive): run the pass from the worker and CLI`.
