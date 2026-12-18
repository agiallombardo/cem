# Core records (part 1 of 3) Implementation Plan

> **On hold (owner, 2026-12-18): no mapping and no schema change.** Do not execute until the owner lifts it.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Any feed whose connector declares a role has its landed records become `core.source_identity` or `core.ticket` rows, kept current by a timed pass in the worker.

**Architecture:** Connectors declare `role` and emit that role's field names; adopters configure source field names, value codes and the customer master. A new `cem.derive` package builds one step per role-declaring loader, compares landed hashes with what it last derived and applies each changed record in a savepoint. Core code names no source system, apart from the ID rule in Global Constraints.

**Tech Stack:** Python 3.12, SQLAlchemy async `text()` SQL, Alembic raw SQL files, Typer, dlt, pytest.

**Spec:** `docs/superpowers/specs/2026-12-18-core-derivation-and-customers-design.md`

## Global Constraints

- No source code, source table name or value code of one installation in `cem.derive`. The one exception: when the customer master is `salesforce`, reference keys are normalised to 18 characters, matching the existing schema's rule.
- Shipped connectors keep their current fields as defaults.
- Configured field and table names are checked against a strict pattern before use in a request. Feeds carry no free text and no personal data.
- Every transaction goes through `cem.db.transaction.transaction(engine, actor)`; the pass uses `system/derive`.
- No advisory locks, no session-level `SET`.
- Errors, logs and reject reasons never quote a source value.
- Migrations are forward-fix only, one `.sql` file in the Alembic transaction, no grants (README documents them).
- `CEM_DERIVE_INTERVAL_S` default 60, 0 off. `CEM_CUSTOMER_MASTER` default unset.
- The repository is public: no real hostnames, IDs or names.
- Gates for every task: `make lint typecheck test`.
- Database tests are marked `integration`. With no Postgres, write them, confirm they collect and skip, and report them as not run.

## Review Focus

1. A landed payload that is gone (partition detached): skip the key, store no hash, do not loop on it.
2. A first run over a very large feed: bounded keyset batches, stop honoured between batches.
3. A record deleted at the source and restored: `source_deleted_at` set, then cleared.
4. A configured source field that is malformed or repeats another: the extract refuses to start.
5. The customer master set after organizations were derived: nothing changes until `cem derive rerun`; documented.

---

### Task 1: Migration 0010

**Files:** Create `migrations/sql/0010_derive.sql`, `migrations/versions/0010_derive.py`. Modify `tests/unit/test_migrations.py`, `README.md`, `docs/superpowers/specs/cem-schema-view.html`.

**Interfaces:**
- Produces `core.derive_state(step text PRIMARY KEY, last_success_at timestamptz, last_error text, last_error_at timestamptz, dirty_from date)` and `core.derived_record(source_system_id smallint NOT NULL REFERENCES core.source_system, entity text NOT NULL, source_key text NOT NULL, payload_hash bytea, derived_at timestamptz NOT NULL DEFAULT now(), created_customer_id bigint REFERENCES core.customer, PRIMARY KEY (source_system_id, entity, source_key))`.

- [ ] **Step 1: Failing test**, modelled on the 0009 test: `(mod.revision, mod.down_revision) == ("0010", "0009")`, `script.get_heads() == ["0010"]`, one `execute`, creates exactly the two tables, no `BEGIN`/`COMMIT` or session state, `downgrade()` raises `NotImplementedError` "forward-fix only". Remove the head assertion from the 0009 test.
- [ ] **Step 2:** `uv run pytest tests/unit/test_migrations.py -q` → fails.
- [ ] **Step 3:** Write both files (copy `0009_extensions.py`; add `core.require_utc_session` triggers as `0002_ingest_control.sql` does). Check the table lists in `tests/integration/rev10_catalog.py` and `test_extensions_db.py`.
- [ ] **Step 4:** README grants for the worker role: `SELECT, INSERT, UPDATE` on both tables, `core.source_identity`, `core.ticket`, `landing.rejected_row`; `SELECT, INSERT, UPDATE, DELETE` on `core.identity_xref`; `SELECT` on `landing.feed`, `landing.source_record`, `landing.source_record_current`, `core.source_system`, `core.code_map`; `INSERT` on `core.audit_log`; `SELECT, INSERT` on `summary.rebuild_queue`. Add the tables to the atlas.
- [ ] **Step 5:** Gates, commit `feat(db): migration 0010 for derive state`.

### Task 2: Change detection and the pass runner

**Files:** Create `src/cem/derive/__init__.py`, `types.py`, `changes.py`, `runner.py`. Modify `src/cem/config.py`. Test `tests/unit/test_derive_runner.py`, `tests/integration/test_derive_db.py`.

**Interfaces:**
- Settings: `derive_interval_s: float = Field(60.0, ge=0)`, `derive_batch_size: int = Field(500, ge=1, le=10_000)`, `customer_master: str | None = None`.
- `types.py` (frozen dataclasses): `Change(source_key: str, payload_hash: bytes, is_deleted: bool)`; `Landed(payload: dict[str, Any], source_updated_at: datetime | None, first_received_at: datetime)`; `StepContext(source_system_id: int, record_url_template: str | None, customer_master_id: int | None, customer_master: str | None, map_changed_at: datetime | None = None, extra: Mapping[str, Any])`; `Step(name: str, source: str, entity: str, apply: Apply, prepare: Prepare | None = None, finish: Finish | None = None)`; `StepResult(step: str, applied: int = 0, rejected: int = 0, skipped: str | None = None, error: str | None = None)`. `Apply = Callable[[AsyncConnection, StepContext, Change, Landed | None], Awaitable[None]]`; `Prepare = Callable[[AsyncConnection, StepContext], Awaitable[StepContext]]`; `Finish = Callable[[AsyncConnection, StepContext], Awaitable[None]]`.
- `changes.py`: `changed_keys(conn, ssid, entity, after: str | None, limit, map_changed_at) -> list[Change]`; `fetch_records(conn, ssid, entity, changes) -> dict[str, Landed]`; `mark_derived(conn, ssid, entity, change)`; `reject(conn, ssid, entity, key, reason)`; `resolve_rejects(conn, ssid, entity, key)`; all async.
- `runner.py`: `run_pass(engine, settings, *, steps: Sequence[Step], stop: asyncio.Event | None = None) -> list[StepResult]`; `derive_loop(engine, settings, steps, stop)`; `rerun(engine, source, entity, actor) -> int`; `safe_error(exc) -> str` (class name, SQLSTATE and constraint name; never the message).

Rules:
- Ensure the step's `derive_state` row (`ON CONFLICT DO NOTHING`).
- Each batch is one transaction that begins `SELECT step FROM core.derive_state WHERE step = :s FOR UPDATE SKIP LOCKED`; no row → `skipped="locked"`.
- No `landing.feed` row for source and entity → `skipped="not registered"`.
- Batches page by `source_key > after`; stop is checked between batches.
- Per record, inside `conn.begin_nested()`: apply, then `resolve_rejects`. On `IntegrityError`, `DataError`, `ValueError` or SQLSTATE class `P0`: roll back the savepoint and `reject` with `derive: <safe_error>`. `mark_derived` in both cases. Anything else fails the step.
- Live change with no `Landed`: no apply, no mark.
- `finish` runs once per step per pass, after the batches, in its own locked transaction, also when nothing changed.
- A failed step stores `safe_error`, logs `derive_step_failed`; later steps run.

`changed_keys` left-joins `source_record_current` to `derived_record`: missing, `payload_hash IS DISTINCT FROM`, or `derived_at < map_changed_at`, ordered by key. `fetch_records` takes the newest `source_record` whose hash and `is_deleted` match the change (a backfilled older version can be newer by `received_at`); `first_received_at` is `min(received_at)` for the key. `reject` uses `ON CONFLICT DO NOTHING`; `resolve_rejects` closes only open rows whose reason starts `derive:`. `rerun` sets `payload_hash = NULL` and keeps the rows.

- [ ] **Step 1: Failing tests** (fake connection, `changes` functions monkeypatched):

```python
async def test_refused_record_is_rejected_and_marked_and_the_next_applies(fake):
    [result] = await run_pass(fake.engine, fake.settings, steps=[fake.step])  # "a" raises ValueError
    assert (result.applied, result.rejected) == (1, 1)
    assert fake.marked == ["a", "b"]
    assert fake.rejects == [("a", "derive: ValueError")]

async def test_missing_payload_is_neither_applied_nor_marked(fake): ...
    # fake.applied == [] and fake.marked == [], and run_pass returns

async def test_failed_step_records_error_and_later_steps_run(fake): ...
    # results[0].error == "RuntimeError" and results[1].applied == 1

async def test_stop_between_batches_ends_the_step(fake): ...
    # batch size 1, three changes, stop set in the first apply -> fake.applied == ["a"]

async def test_finish_runs_with_no_changes(fake): ...

def test_safe_error_never_carries_the_message():
    assert safe_error(RuntimeError("secret-value")) == "RuntimeError"
```

- [ ] **Step 2:** `uv run pytest tests/unit/test_derive_runner.py -q` → fails.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Integration tests: a change is applied once; `rerun` keeps `created_customer_id`; a held step row gives `skipped="locked"`.
- [ ] **Step 5:** Gates, commit `feat(derive): change detection and pass runner`.

### Task 3: Connector roles

**Files:** Create `src/cem/derive/roles.py`. Modify `src/cem/ingestion/base.py`, `registry.py`, `sources/salesforce_account.py`, `sources/servicenow_ticket.py`. Test `tests/unit/test_registry.py`.

**Interfaces:**
- `ROLES = ("account", "organization", "ticket")`; `ROLE_FIELDS: Mapping[str, frozenset[str]]`, each including `source_key` and `source_updated_at`, plus:
  - account: `source_name`, `source_parent_key`
  - organization: `source_name`, `reference_key`
  - ticket: `source_number`, `source_class`, `source_status`, `source_severity`, `source_priority`, `source_company_key`, `opened_at`, `resolved_at`, `closed_at`, `acknowledged_at`, `first_response_at`, `time_worked_seconds`
- `Loader.role: ClassVar[str | None] = None`.

- [ ] **Step 1: Failing tests:** registering a loader with `role="invoice"` raises `ValueError` naming `ROLES`; a loader with a `feed` whose allow-list has a name outside its role's fields raises `ValueError`; a loader with no role registers; the shipped loaders report `"account"` and `"ticket"`.
- [ ] **Step 2:** `uv run pytest tests/unit/test_registry.py -q` → fails.
- [ ] **Step 3:** Implement. `roles.py` imports nothing from `cem.ingestion` (no cycle).
- [ ] **Step 4:** Gates, commit `feat(ingestion): connectors declare a role`.

### Task 4: Configurable source fields and the organization feed

**Files:** Modify `src/cem/ingestion/extract/http.py`, `salesforce.py`, `servicenow.py`, `feeds.py`, `staging.py`, `__init__.py`, `docs/ingestion-dlt.md`. Create `src/cem/ingestion/sources/servicenow_company.py`. Test `tests/unit/extract/test_sources.py`, `test_staging.py`.

**Interfaces:**
- `http.field_map(section: str, entity: str, defaults: Mapping[str, str], pattern: str) -> dict[str, str]` — `defaults` and result are source field → payload name. Setting `sources.<section>.<entity>_field_<payload name>` replaces the source field. `source_key` and `source_updated_at` are not configurable.
- `SERVICENOW_COMPANY` feed (`entity="company"`, allow `source_key, source_name, reference_key, source_updated_at`); `ServiceNowCompanyLoader` (`load_kind="full_compare"`, `role="organization"`).

Company table: `sources.servicenow.company_table`, default `core_company`. `reference_key` has no default source field. Field patterns: Salesforce `[A-Za-z][A-Za-z0-9_]*`, ServiceNow `[a-z0-9_]+`. Share ServiceNow's keyset paging; do not copy it.

- [ ] **Step 1: Failing tests:**

```python
def test_field_map_uses_defaults_and_overrides(settings):
    settings({"sources.servicenow.ticket_field_source_severity": "u_sev"})
    out = field_map("servicenow", "ticket", TICKET_FIELDS, r"[a-z0-9_]+")
    assert out["u_sev"] == "source_severity" and "severity" not in out

@pytest.mark.parametrize("bad", ["a b", "a,b", "x^ORsys_id", "number"])  # "number" is already used
def test_field_map_refuses_bad_or_repeated_fields(settings, bad):
    settings({"sources.servicenow.ticket_field_source_severity": bad})
    with pytest.raises(SourceConfigError):
        field_map("servicenow", "ticket", TICKET_FIELDS, r"[a-z0-9_]+")
```

Source tests: unconfigured account SOQL and ticket `sysparm_fields` are unchanged; the company request goes to `/api/now/table/core_company` with `sys_id,name,sys_updated_on`; with `company_field_reference_key=u_crm_id` it is requested and emitted as `reference_key`. Staging test: an all-null `reference_key` column reads back null.

- [ ] **Step 2:** `uv run pytest tests/unit/extract -q` → new tests fail.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Document the field settings (warning that a configured field must hold no free text or personal data), the company feed, its registration SQL (`full_compare`, daily) and index, and the needed read access.
- [ ] **Step 5:** Gates, commit `feat(ingestion): configurable source fields and organization feed`.

### Task 5: Identity steps

**Files:** Create `src/cem/derive/identities.py`, `steps.py`. Test `tests/unit/test_derive_identities.py`, `tests/integration/test_derive_db.py`.

**Interfaces:**
- `record_url(template: str | None, key: str) -> str | None`; `ensure_identity(conn, ssid, kind, key, url) -> int`; `identity_step(source: str, entity: str, kind: str) -> Step`.
- `steps.build_steps(loaders: Iterable[type[Loader]]) -> list[Step]`: one per loader with a role, named `<source>/<entity>`, ordered account, organization, ticket (tickets added in Task 6).

Upsert on `(source_system_id, entity_kind, source_key)`; write name, parent key (account), URL, `source_updated_at`; clear `source_deleted_at`; bump `last_seen_at`. A deleted change only sets `source_deleted_at` where NULL. An organization with `reference_key`, when a master is configured and is not its own source, keeps exactly one `field_reference` `identity_xref` to the master; none when the key is absent or (master `salesforce`) invalid. `manual` xrefs are never touched; unchanged ones are not updated. `finish` fills `ref_identity_id` where the master's account identity now exists.

- [ ] **Step 1: Failing tests:**

```python
def test_record_url_encodes_the_key():
    assert record_url("https://x.example/{key}", "a b") == "https://x.example/a%20b"
    assert record_url(None, "k") is None

def test_steps_follow_roles_not_source_names():
    steps = build_steps([MadeUpTickets, MadeUpOrgs, NoRole, MadeUpAccounts])
    assert [s.name for s in steps] == ["acme/clients", "helpdesk/firms"]  # tickets join in Task 6
```

Integration, with made-up source codes: account create, rename, delete, restore; organization before account leaves `ref_identity_id` NULL until the account step; changed reference leaves one xref; no master leaves none.

- [ ] **Step 2:** `uv run pytest tests/unit/test_derive_identities.py -q` → fails.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Gates, commit `feat(derive): identities from account and organization feeds`.

### Task 6: Ticket step

**Files:** Create `src/cem/derive/mapping.py`, `tickets.py`. Modify `steps.py`, `docs/ingestion-dlt.md`. Test `tests/unit/test_derive_mapping.py`, `tests/integration/test_derive_db.py`.

**Interfaces:**
- `CodeMaps = Mapping[tuple[str, str], str]` keyed `(code_kind, source_value)`; `TicketFields` (the `core.ticket` columns written, `opened_at: datetime`, `opened_at_is_estimated: bool`); `map_ticket(payload, codes, first_seen) -> TicketFields`; `ticket_step(source: str, entity: str) -> Step`.

- [ ] **Step 1: Failing tests:**

```python
SEEN = datetime(2026, 1, 2, tzinfo=UTC)

def test_unmapped_values_default():
    t = map_ticket({"source_status": "7", "source_class": "x"}, {}, SEEN)
    assert (t.norm_status, t.norm_severity, t.norm_priority, t.norm_class) == (
        "unknown", "unknown", "unknown", "other")

def test_mapped_values():
    codes = {("status", "done"): "resolved", ("severity", "S1"): "critical"}
    t = map_ticket({"source_status": "done", "source_severity": "S1"}, codes, SEEN)
    assert (t.norm_status, t.norm_severity) == ("resolved", "critical")

def test_missing_opened_at_is_flagged():
    t = map_ticket({}, {}, SEEN)
    assert (t.opened_at, t.opened_at_is_estimated) == (SEEN, True)

@pytest.mark.parametrize("field,value", [("resolved_at", "secret-value"), ("time_worked_seconds", "-1")])
def test_bad_value_raises_without_quoting_it(field, value):
    with pytest.raises(ValueError) as exc:
        map_ticket({field: value}, {}, SEEN)
    assert value not in str(exc.value)
```

- [ ] **Step 2:** `uv run pytest tests/unit/test_derive_mapping.py -q` → fails.
- [ ] **Step 3:** Implement. `prepare` loads the source's `ticket` code maps and sets `map_changed_at = max(updated_at)`. `apply` calls `ensure_identity(..., "organization", source_company_key, None)` when present, then upserts on `(source_system_id, source_key)` with `WHERE (...) IS DISTINCT FROM (...)`. An estimated `opened_at` never replaces a stored one. `origin`, audit mode, parent and migration columns are never written. A deleted change only sets `source_deleted_at`. Extend the Task 5 ordering test with `"helpdesk/cases"` last.
- [ ] **Step 4:** Integration: unchanged second pass keeps `updated_at`; a new code map row re-maps; one refused record gives one open `rejected_row` while the other commits; a ticket before its organization gets a nameless identity later named; writes queue `summary.rebuild_queue` rows.
- [ ] **Step 5:** Document that codes must be mapped, with one example `INSERT INTO core.code_map` labelled as made-up values.
- [ ] **Step 6:** Gates, commit `feat(derive): tickets into core`.

### Task 7: CLI, worker and documentation

**Files:** Modify `src/cem/cli.py`, `src/cem/ingestion/worker.py`, `docs/ingestion-dlt.md`, `README.md`, `.env.example` if present. Test `tests/unit/test_cli.py`, `test_worker.py`, `test_config.py`.

**Interfaces:**
- `cem derive run` (a line per step; `EXIT_FAILED` if any error), `cem derive rerun <source> <entity>` (prints keys cleared), `cem derive status`.
- `Worker.__init__(..., background: Callable[[asyncio.Event], Awaitable[None]] | None = None)`.

`Worker.run` runs `background(stop)` beside the slots unless `once`, and cancels it with `cancel_and_wait` when they end; its failure never stops them. `check_pool_size` needs one more connection when it is set. `cem ingest worker` passes a `derive_loop` over `build_steps(all_loaders())` when the interval is above 0. The loop runs at once, then each interval; a failed pass is logged and retried.

- [ ] **Step 1: Failing tests:** the three commands with `run_pass`/`rerun` monkeypatched; `background` starts and is cancelled at stop; `once=True` never calls it; interval 0 passes `None`; `CEM_DERIVE_INTERVAL_S=-1` is rejected.
- [ ] **Step 2:** run them → fail.
- [ ] **Step 3:** Implement; keep `tests/unit/test_log_canary.py` green.
- [ ] **Step 4:** Document the pass, commands and settings; how to add a connector with a role; that changing `CEM_CUSTOMER_MASTER` needs `cem derive rerun` for organization feeds; that a quiet pass still compares every landed key.
- [ ] **Step 5:** Gates, commit `feat(derive): run the pass from the worker and CLI`.
