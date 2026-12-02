"""Hub schema revision 10 (2026-11-27 draft): cut-over windows, per-statement rebuild queue, http(s) URL checks.

Executes migrations/sql/0008_schema_rev10.sql as raw SQL, in this order: (1) read-only pre-flight, (2) the
unique index the new core.merge_customer infers with ON CONFLICT (CONCURRENTLY, before the file commits),
(3) the file, (4) the remaining indexes (CONCURRENTLY) and one VALIDATE per table, all in autocommit after the
file's transaction committed, (5) in the transaction that stamps the version: every index and constraint is
checked, and a missing one raises, so that Alembic stays at 0007 and a re-run repairs it. Run ONE upgrade at a
time: the file's transaction and the final check lock the alembic_version row first and refuse to go on when the version
is no longer 0007 (another upgrade finished, or whatever the table holds then), and an index that an earlier run left
behind is dropped only while the version is 0007. See the header of the SQL file for what changes, the locks and the re-run
rules.

Revision ID: 0008
Revises: 0007
"""

from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from alembic import op
from alembic.util import CommandError

revision: str = "0008"
down_revision: str | None = "0007"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0008_schema_rev10.sql"

# Forward-fix policy (README "Deploying migrations"): no downgrade. Take a backup / PITR point before
# the upgrade; to go back, restore it or ship a new migration that fixes forward.
FORWARD_FIX_ONLY = (
    "forward-fix only: restore the pre-upgrade backup / PITR point or ship a new migration "
    "(README, 'Deploying migrations')"
)

# ---- pre-flight (read-only) --------------------------------------------------------------------
# Rows the new CHECKs would refuse. The error names table.column and a count, never a value.
URL_COLUMNS: tuple[tuple[str, str], ...] = (
    ("core.source_system", "record_url_template"),
    ("core.source_identity", "source_url"),
    ("core.ticket", "source_url"),
    ("core.alert", "source_url"),
    ("core.deal", "source_url"),
    ("core.sold_line", "source_url"),
    ("core.automation_rule", "source_url"),
    ("core.health_finding", "source_url"),
    ("core.journey_event", "source_url"),
)
URL_VIOLATION_SQL = (
    "SELECT count(*) FROM {table} WHERE {col} IS NOT NULL AND {col} !~* '^https?://'"
)
# Queue rows the conversion in the SQL file cannot fix: a day-scope row without an identity that names
# a customer, and an all_sold row that names a target (the new target checks refuse both).
QUEUE_UNFIXABLE_SQL = (
    "SELECT count(*) FROM summary.rebuild_queue "
    "WHERE (scope IN ('ticket_day', 'alert_day') AND source_identity_id IS NULL AND customer_id IS NOT NULL) "
    "OR (scope = 'all_sold' AND (source_identity_id IS NOT NULL OR customer_id IS NOT NULL))"
)
# Groups of open proposals for one (identity, customer): identity_link_open_proposal_uq refuses them.
DUPLICATE_PROPOSAL_SQL = (
    "SELECT count(*) FROM (SELECT 1 FROM core.identity_link "
    "WHERE link_status = 'proposed' AND valid_to IS NULL "
    "GROUP BY source_identity_id, customer_id HAVING count(*) > 1) d"
)
# Customers on a loop of COALESCE(merged_into_customer_id, parent_customer_id): the cut-over window views walk
# that chain for at most 40 levels and would compute wrong windows. Each customer is walked on its own, one step at
# a time, and the walk stops when it is back at its start or after 41 steps (no path array: a customer that only
# leads INTO a loop ends at the bound and is not counted). A loop is found when it holds up to 41 customers; a
# longer one is beyond what the views read anyway. The README query is this walk listing the members.
CUSTOMER_WALK = (
    "WITH RECURSIVE walk(start_id, customer_id, lvl) AS ("
    "SELECT customer_id, COALESCE(merged_into_customer_id, parent_customer_id), 1 FROM core.customer "
    "WHERE COALESCE(merged_into_customer_id, parent_customer_id) IS NOT NULL "
    "UNION ALL "
    "SELECT w.start_id, COALESCE(c.merged_into_customer_id, c.parent_customer_id), w.lvl + 1 "
    "FROM walk w JOIN core.customer c ON c.customer_id = w.customer_id "
    "WHERE w.customer_id <> w.start_id AND w.lvl < 41 "
    "AND COALESCE(c.merged_into_customer_id, c.parent_customer_id) IS NOT NULL"
    ") "
)
CUSTOMER_LOOP_SQL = (
    CUSTOMER_WALK + "SELECT count(DISTINCT start_id) FROM walk WHERE customer_id = start_id"  # noqa: S608
)
# The pre-flight and the checks below must not depend on the caller's search_path (transaction-local).
PIN_SEARCH_PATH = "SET LOCAL search_path = pg_catalog, pg_temp"
# A database or role default of quote_all_identifiers = on would quote every name the catalog functions return (the
# pre-flight compares names, the final check compares index definitions): switched off next to the search_path.
PIN_QUOTING = "SET LOCAL quote_all_identifiers = off"

# Objects the file drops (the views without CASCADE, so that a dependent of the operator's blocks the DROP with 2BP01 and,
# before this check, left half state A on every attempt). A name that does not exist (a re-run, or head) is ignored.
DROPPED_VIEWS: tuple[str, ...] = (
    "core.v_deal_offering",
    "core.v_deal_review",
    "summary.v_rebuild_pending",
    "core.v_cutover_identity",
)
DROPPED_FUNCTIONS: tuple[str, ...] = (
    "core.cutover_window(text)",
    "core.ticket_chain_head(bigint)",
    "core.ticket_effective_parent(bigint)",
    "core.deal_quantity(text,numeric,numeric,numeric)",
)
# The dependents the file itself replaces before it drops the objects above (each is one of the file's own views, spelled
# as the query below spells it; a view the file drops is not listed: its own rule is skipped by the query). The
# integration test compares this list with the catalog at 0007 and at head, so that it can only ever name the file's own
# objects and never hides an operator's.
FILE_DEPENDENTS: tuple[str, ...] = (
    "view core.v_after_cutover_record",
    "view core.v_alert_effective",
    "view core.v_cutover_window",
    "view core.v_health_finding_effective",
    "view core.v_ticket_audit_mode",
    "view core.v_ticket_effective",
    "view core.v_ticket_live",
)


def _safe(text: str) -> str:
    """A name or version read from the catalog, as it may be printed: control characters (an ESC, a newline) are escaped."""
    return "".join(
        c if c.isprintable() else c.encode("unicode_escape").decode("ascii") for c in text
    )


def _array(names: tuple[str, ...]) -> str:
    return "ARRAY[" + ", ".join(f"'{n}'" for n in names) + "]"


# What depends (pg_depend, normal dependencies) on the dropped views, on their row and array types and on the dropped
# functions: a view or materialized view through its `_RETURN` rule (named by its relation, and left out when it is one
# of the file's own views), a rule of another kind (named by pg_describe_object, `rule <name> on view <view>`), a function
# (a SQL-standard BEGIN ATOMIC body or a signature that names the row type), a constraint, a column default, a policy, a
# trigger, an index, a column of that type (a column of a view counts as the view). A rule on a dropped view dies with
# the view, so two of its dependencies are left out: its `_RETURN` rule, and a rule's reference to its OWN view (the
# view's relation or its row or array type). Every other reference of such a rule is reported: a rule that reads or calls
# another object the file drops can stop that DROP with 2BP01 when the file drops that object first (the order is
# v_deal_review, v_deal_offering, v_rebuild_pending, deal_quantity, cutover_window, v_cutover_identity, ...). The query
# is conservative: it also reports a rule that names an object the file drops only after the rule's view.
# Not covered: the text of a plpgsql or SQL-string function body (PostgreSQL records no dependency for it).
# Run with search_path = pg_catalog, pg_temp and quote_all_identifiers = off, so that every name is schema-qualified.
_VIEW_LABEL = (
    "(SELECT CASE c.relkind WHEN 'm' THEN 'materialized view ' ELSE 'view ' END || c.oid::regclass::text "
    "FROM pg_class c WHERE c.oid = {oid})"
)
DEPENDENTS_SQL = (
    "WITH dropped_rel AS ("  # noqa: S608
    f"SELECT to_regclass(n)::oid AS oid FROM unnest({_array(DROPPED_VIEWS)}) n WHERE to_regclass(n) IS NOT NULL), "
    "target(classid, objid) AS ("
    "SELECT 'pg_class'::regclass::oid, oid FROM dropped_rel "
    "UNION ALL SELECT 'pg_type'::regclass::oid, t.oid FROM pg_type t JOIN dropped_rel r ON t.typrelid = r.oid "
    "UNION ALL SELECT 'pg_type'::regclass::oid, t.typarray FROM pg_type t JOIN dropped_rel r ON t.typrelid = r.oid "
    "WHERE t.typarray <> 0 "
    f"UNION ALL SELECT 'pg_proc'::regclass::oid, to_regprocedure(n)::oid FROM unnest({_array(DROPPED_FUNCTIONS)}) n "
    "WHERE to_regprocedure(n) IS NOT NULL) "
    "SELECT dependent FROM ("
    "SELECT DISTINCT CASE "
    "WHEN d.classid = 'pg_rewrite'::regclass AND EXISTS "
    "(SELECT 1 FROM pg_rewrite r WHERE r.oid = d.objid AND r.rulename = '_RETURN') "
    "THEN "
    + _VIEW_LABEL.format(oid="(SELECT r.ev_class FROM pg_rewrite r WHERE r.oid = d.objid)")
    + " "
    "WHEN d.classid = 'pg_class'::regclass AND d.objsubid <> 0 AND EXISTS "
    "(SELECT 1 FROM pg_class c WHERE c.oid = d.objid AND c.relkind IN ('v', 'm')) "
    "THEN " + _VIEW_LABEL.format(oid="d.objid") + " "  # noqa: S608
    "ELSE pg_describe_object(d.classid, d.objid, d.objsubid) END AS dependent "
    "FROM pg_depend d JOIN target t ON t.classid = d.refclassid AND t.objid = d.refobjid "
    "WHERE d.deptype = 'n' AND NOT (d.classid = 'pg_rewrite'::regclass AND EXISTS "
    "(SELECT 1 FROM pg_rewrite r WHERE r.oid = d.objid AND r.ev_class IN (SELECT oid FROM dropped_rel) "
    "AND (r.rulename = '_RETURN' "
    "OR (d.refclassid = 'pg_class'::regclass AND d.refobjid = r.ev_class) "
    "OR (d.refclassid = 'pg_type'::regclass AND EXISTS (SELECT 1 FROM pg_type t WHERE t.typrelid = r.ev_class "
    "AND d.refobjid IN (t.oid, t.typarray))))))) x "
    f"WHERE dependent <> ALL ({_array(FILE_DEPENDENTS)}) ORDER BY dependent"
)
SHOWN_DEPENDENTS = 10


# ---- indexes, built CONCURRENTLY (no SHARE lock, loaders keep writing; cannot run in a transaction) ----
@dataclass(frozen=True)
class IndexSpec:
    schema: str
    table: str
    name: str
    definition: str  # what follows CREATE INDEX <name> ON <schema>.<table>
    indexdef: (
        str  # pg_get_indexdef of the finished index, search_path = pg_catalog (the draft's own)
    )
    unique: bool = False


UNIQUE_INDEX = IndexSpec(
    "core",
    "identity_link",
    "identity_link_open_proposal_uq",
    "(source_identity_id, customer_id) WHERE link_status = 'proposed' AND valid_to IS NULL",
    "CREATE UNIQUE INDEX identity_link_open_proposal_uq ON core.identity_link USING btree "
    "(source_identity_id, customer_id) WHERE ((link_status = 'proposed'::text) AND (valid_to IS NULL))",
    unique=True,
)
# rebuild_queue_scope_day_idx is FIRST: it serves the trigger probes on summary.rebuild_queue while the other
# queue indexes below are dropped and built again. load_batch_success_idx is rebuilt only to match the draft
# (landing.v_feed_health uses 0003's load_batch_last_success_idx).
_INDEXES: tuple[IndexSpec, ...] = (
    IndexSpec(
        "summary",
        "rebuild_queue",
        "rebuild_queue_scope_day_idx",
        "(scope, queued_xid, from_day) WHERE processed_at IS NULL",
        "CREATE INDEX rebuild_queue_scope_day_idx ON summary.rebuild_queue USING btree "
        "(scope, queued_xid, from_day) WHERE (processed_at IS NULL)",
    ),
    IndexSpec(
        "core",
        "source_identity",
        "source_identity_sfkey_idx",
        "(lower(core.sf_id18(source_key)))",
        "CREATE INDEX source_identity_sfkey_idx ON core.source_identity USING btree "
        "(lower(core.sf_id18(source_key)))",
    ),
    IndexSpec(
        "summary",
        "rebuild_queue",
        "rebuild_queue_done_idx",
        "(processed_at) WHERE processed_at IS NOT NULL",
        "CREATE INDEX rebuild_queue_done_idx ON summary.rebuild_queue USING btree (processed_at) "
        "WHERE (processed_at IS NOT NULL)",
    ),
    IndexSpec(
        "summary",
        "rebuild_queue",
        "rebuild_queue_identity_idx",
        "(source_identity_id, queued_xid) WHERE processed_at IS NULL AND source_identity_id IS NOT NULL",
        "CREATE INDEX rebuild_queue_identity_idx ON summary.rebuild_queue USING btree "
        "(source_identity_id, queued_xid) WHERE ((processed_at IS NULL) AND (source_identity_id IS NOT NULL))",
    ),
    IndexSpec(
        "summary",
        "rebuild_queue",
        "rebuild_queue_customer_idx",
        "(customer_id, queued_xid) WHERE processed_at IS NULL AND customer_id IS NOT NULL",
        "CREATE INDEX rebuild_queue_customer_idx ON summary.rebuild_queue USING btree "
        "(customer_id, queued_xid) WHERE ((processed_at IS NULL) AND (customer_id IS NOT NULL))",
    ),
    IndexSpec(
        "landing",
        "load_batch",
        "load_batch_success_idx",
        "(source_system_id, entity, finished_at DESC NULLS LAST) WHERE status = 'succeeded'",
        "CREATE INDEX load_batch_success_idx ON landing.load_batch USING btree "
        "(source_system_id, entity, finished_at DESC NULLS LAST) WHERE (status = 'succeeded'::text)",
    ),
)
_OLD_INDEXES = (("summary", "rebuild_queue_ticket_day_idx"),)
# (valid, definition, being built by a session right now) of the index of that name. A build by another login role
# shows in pg_stat_progress_create_index with index_relid NULL (the view hides it from a role that is not a member of
# that role), so an INVALID index of that name plus such a row in this database counts as being built.
_BUILDING = (
    "FROM pg_stat_progress_create_index p "
    "WHERE p.datid = (SELECT d.oid FROM pg_database d WHERE d.datname = current_database())"
)
_INDEX_STATE_SQL = (
    "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid), "  # noqa: S608
    f"(EXISTS (SELECT 1 {_BUILDING} AND p.index_relid = i.indexrelid) "
    f"OR (NOT i.indisvalid AND EXISTS (SELECT 1 {_BUILDING} AND p.index_relid IS NULL))) "
    "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
    "WHERE c.relname = :name AND c.relnamespace = CAST(:schema AS regnamespace)"
)
_OLD_INDEX_EXISTS_SQL = "SELECT to_regclass(:name) IS NOT NULL"
VERSION_LOCK_SQL = "SELECT version_num FROM alembic_version FOR UPDATE"
_CONSTRAINT_STATE_SQL = (
    "SELECT convalidated FROM pg_constraint "
    "WHERE conrelid = CAST(:table AS regclass) AND conname = :name"
)

# One ALTER per table, all that table's clauses in it: one lock, one scan. Run after the file's
# transaction committed: VALIDATE takes SHARE UPDATE EXCLUSIVE only. Until then the NOT VALID checks
# already guard every new or updated row.
_VALIDATE: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("core.source_system", ("source_system_record_url_template_check",)),
    ("core.source_identity", ("source_identity_source_url_check",)),
    ("core.ticket", ("ticket_source_url_check",)),
    ("core.alert", ("alert_source_url_check",)),
    ("core.deal", ("deal_source_url_check",)),
    ("core.sold_line", ("sold_line_source_url_check",)),
    ("core.automation_rule", ("automation_rule_source_url_check",)),
    ("core.health_finding", ("health_finding_source_url_check",)),
    ("core.journey_event", ("journey_event_source_url_check",)),
    (
        "summary.rebuild_queue",
        ("rebuild_queue_scope_check", "rebuild_queue_check", "rebuild_queue_check1"),
    ),
)


def _preflight() -> None:
    bind = op.get_bind()
    bind.execute(sa.text(PIN_SEARCH_PATH))  # transaction-local; the autocommit block below ends it
    bind.execute(sa.text(PIN_QUOTING))
    problems: list[str] = []
    for table, col in URL_COLUMNS:
        n = bind.execute(sa.text(URL_VIOLATION_SQL.format(table=table, col=col))).scalar_one()
        if n:
            problems.append(f"{table}.{col}: {n} row(s) are not an http(s) URL")
    n = bind.execute(sa.text(QUEUE_UNFIXABLE_SQL)).scalar_one()
    if n:
        problems.append(
            f"summary.rebuild_queue: {n} row(s) name a customer or identity the new scope checks refuse"
        )
    n = bind.execute(sa.text(DUPLICATE_PROPOSAL_SQL)).scalar_one()
    if n:
        problems.append(f"core.identity_link: {n} group(s) of duplicate open proposals")
    n = bind.execute(sa.text(CUSTOMER_LOOP_SQL)).scalar_one()
    if n:
        problems.append(
            f"core.customer: {n} customer(s) on a loop of merged_into_customer_id / parent_customer_id"
        )
    dependents = [row[0] for row in bind.execute(sa.text(DEPENDENTS_SQL)).fetchall()]
    if dependents:
        shown = ", ".join(_safe(d) for d in dependents[:SHOWN_DEPENDENTS])
        more = len(dependents) - SHOWN_DEPENDENTS
        problems.append(
            f"{len(dependents)} object(s) depend on objects 0008 drops: {shown}"
            + (f" and {more} more" if more > 0 else "")
        )
    if problems:
        raise CommandError(
            "0008 pre-flight: " + "; ".join(problems) + "; see README 'Deploying migrations'"
        )


def _version_found(versions: list[str]) -> str:
    """Why the version is not 0007, for a message: another upgrade finished (the table holds 0008), or what it holds."""
    if versions == ["0008"]:
        return "another upgrade finished"
    return "found: " + (", ".join(_safe(v) for v in versions) or "no version row")


def _lock_version(bind: Any, tail: str) -> None:
    """First statements of a transaction that goes on only while the version is 0007: READ COMMITTED (the lock wait must
    end in a re-read of the row, whatever the database's default isolation is), then the row lock on alembic_version
    (the caller's search_path finds the table, as Alembic itself does; a lock wait ends after 5 s). A second upgrade that
    began earlier waits here for the first one's file or stamp and then sees the version it left."""
    bind.execute(sa.text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
    bind.execute(sa.text("SET LOCAL lock_timeout = '5s'"))
    versions = [r[0] for r in bind.execute(sa.text(VERSION_LOCK_SQL)).fetchall()]
    if versions != ["0007"]:
        raise CommandError(
            f"0008: the version is no longer 0007 ({_version_found(versions)}); " + tail
        )


def _require_0007(name: str) -> None:
    """Right before an index that an earlier run left behind is dropped (autocommit, no lock): the version must still be
    0007. A second upgrade that began late and found a leftover (another upgrade's index being built, or one that is
    valid already) would otherwise drop an index of a database that is stamped 0008."""
    rows = op.get_bind().execute(sa.text("SELECT version_num FROM alembic_version")).fetchall()
    versions = [r[0] for r in rows]
    if versions != ["0007"]:
        raise CommandError(
            f"0008: the version is no longer 0007 ({_version_found(versions)}); index {name} was not dropped"
        )


def _index_state(spec: IndexSpec) -> tuple[bool, str, bool] | None:
    row = (
        op.get_bind()
        .execute(sa.text(_INDEX_STATE_SQL), {"name": spec.name, "schema": spec.schema})
        .first()
    )
    return None if row is None else (bool(row[0]), str(row[1]), bool(row[2]))


def _unqualified(indexdef: str) -> str:
    """pg_get_indexdef spells a function the caller's search_path can see without its schema: compare sf_id18 with
    and without `core.` as the same (the table is always qualified, the rest is pg_catalog), and a database default of
    quote_all_identifiers = on quotes every name (no name here needs quotes: they are removed). The final check (_verify)
    pins search_path and quoting and compares exactly."""
    return indexdef.replace('"', "").replace("core.sf_id18(", "sf_id18(")


def _build_index(spec: IndexSpec) -> None:
    """CREATE INDEX CONCURRENTLY IF NOT EXISTS. First drop what is in the way: an invalid leftover of an
    interrupted build, and an index of that name with another definition (an earlier revision's). An index
    that another session is building right now is not touched: a second upgrade is running."""
    name = f"{spec.schema}.{spec.name}"
    state = _index_state(spec)
    if state is not None:
        valid, indexdef, building = state
        if building:
            raise CommandError(
                f"0008: index {name} is being built by another session; run one upgrade at a time"
            )
        if not valid or _unqualified(indexdef) != _unqualified(spec.indexdef):
            _require_0007(name)
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
    try:
        op.execute(
            f"CREATE {'UNIQUE ' if spec.unique else ''}INDEX CONCURRENTLY IF NOT EXISTS {spec.name} "
            f"ON {spec.schema}.{spec.table} {spec.definition}"
        )
    except Exception:
        # A failed concurrent build leaves an invalid index behind: drop it (best effort), unless another
        # session is building one of that name, and re-raise.
        with suppress(Exception):
            state = _index_state(spec)
            if state is not None and not state[0] and not state[2]:
                _require_0007(name)
                op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {name}")
        raise


def _verify() -> None:
    """Runs in the transaction that stamps the version: raise (Alembic stays at 0007, a re-run repairs) unless
    every index exists, is valid and has the draft's definition, the old index is gone and every new check is
    validated. The savepoint keeps the pinned search_path out of the version stamp's own statements."""
    bind = op.get_bind()
    # before the checks, and before the savepoint (SET TRANSACTION is refused in a subtransaction): a second upgrade's
    # file either committed already (the checks below see its NOT VALID constraints and raise) or waits for the stamp
    _lock_version(bind, "this run stamps nothing")
    problems: list[str] = []
    with bind.begin_nested() as savepoint:
        bind.execute(sa.text(PIN_SEARCH_PATH))
        bind.execute(sa.text(PIN_QUOTING))
        for spec in (UNIQUE_INDEX, *_INDEXES):
            state = _index_state(spec)
            name = f"{spec.schema}.{spec.name}"
            if state is None:
                problems.append(f"index {name} is missing")
            elif not state[0]:
                problems.append(f"index {name} is not valid")
            elif state[1] != spec.indexdef:
                problems.append(f"index {name} has another definition than the draft's")
        for schema, name in _OLD_INDEXES:
            exists = bind.execute(sa.text(_OLD_INDEX_EXISTS_SQL), {"name": f"{schema}.{name}"})
            if exists.scalar_one():
                problems.append(f"the old index {schema}.{name} still exists")
        for table, constraints in _VALIDATE:
            for constraint in constraints:
                row = bind.execute(
                    sa.text(_CONSTRAINT_STATE_SQL), {"table": table, "name": constraint}
                ).first()
                if row is None:
                    problems.append(f"constraint {table}.{constraint} is missing")
                elif not row[0]:
                    problems.append(f"constraint {table}.{constraint} is not validated")
        savepoint.rollback()
    if problems:
        raise CommandError(
            "0008 is not complete: "
            + "; ".join(problems)
            + "; the version stays at 0007, run `cem db upgrade` again"
        )


def upgrade() -> None:
    _preflight()
    with op.get_context().autocommit_block():
        # The new core.merge_customer infers this index with ON CONFLICT: it must exist before the file
        # commits. A duplicate that appeared after the pre-flight fails the build here.
        _build_index(UNIQUE_INDEX)
    # autocommit_block restored the connection to transaction mode (psycopg opens the transaction with
    # the first statement): the file must run inside one, its SET LOCAL and the lock block need it.
    raw = op.get_bind().connection.driver_connection
    if raw.autocommit:  # type: ignore[union-attr]
        raise CommandError("0008: the SQL file would run outside a transaction")
    # The file's transaction starts here: lock the version row first. A second upgrade that passed the steps above while
    # the first one stamped 0008 stops here, before the file re-adds NOT VALID checks to a stamped database. The file's
    # own SET TRANSACTION ISOLATION LEVEL READ COMMITTED repeats the level set here, which PostgreSQL allows.
    _lock_version(op.get_bind(), "nothing was changed by this run")
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))
    with op.get_context().autocommit_block():
        # No session-level SET / RESET here: behind the transaction-mode pooler consecutive autocommit
        # statements can land on different backends (see 0003). Every statement below runs on the
        # server's defaults: CREATE INDEX CONCURRENTLY and VALIDATE take SHARE UPDATE EXCLUSIVE only and
        # block no writer; the index steps wait for transactions older than their snapshot (database-wide),
        # so run it in a quiet window; a re-run is safe. Run ONE upgrade at a time.
        for spec in _INDEXES:
            _build_index(spec)
        for schema, name in _OLD_INDEXES:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {schema}.{name}")
        for table, constraints in _VALIDATE:
            clauses = ", ".join(f"VALIDATE CONSTRAINT {c}" for c in constraints)
            op.execute(f"ALTER TABLE {table} {clauses}")
    # Back in the migration's transaction, the one that stamps the version: nothing may be missing.
    _verify()


def downgrade() -> None:
    raise NotImplementedError(FORWARD_FIX_ONLY)
