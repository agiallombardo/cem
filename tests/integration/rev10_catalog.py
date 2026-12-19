"""Catalog snapshots and a comparison of two databases, for the revision-10 migration tests.

``snapshot`` reads everything that defines the four schemas (core, fin, landing, summary) from the
catalog with ``search_path = pg_catalog`` (so every name comes back schema-qualified). ``compare``
returns the differences as ``(kind, key)`` pairs; ``unexpected`` removes the allowlisted ones and
reports allowlist entries that no longer differ. The two deliberately changed views are not allowlisted:
``with_changed_views`` builds what the migrated text must be (the draft's view text with the listed
substitutions) and the comparison demands equality with it.

What is NOT compared: object owners; the CLUSTER mark of a table (pg_index.indisclustered); the comments of
triggers; per-index-column statistics targets; and the details of the ingest service's objects (landing.ingest_job,
parity_*, full_compare_*, shadow_record, their functions and views): the draft has none of them, so they are
allowlisted as a whole and nothing checks their definitions here. Two databases that differ only in those
compare equal.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import psycopg

REPO = Path(__file__).resolve().parents[2]
DRAFT = REPO / "docs" / "superpowers" / "specs" / "2026-11-27-cem-schema-draft.sql"

_SCHEMAS = "('core', 'fin', 'landing', 'summary')"

# Reference (lookup) tables whose rows are compared: a table here is either seeded (its rows are part of the design) or
# empty on purpose (its sample rows are the example seed pack, seeds/example/, which is not part of the schema).
SEEDED_TABLES = (
    "core.norm_status",
    "core.norm_identity_status",
    "core.norm_deal_stage",
    "core.norm_severity",
    "core.norm_priority",
    "core.norm_class",
    "core.source_domain",
    "core.team_function",
    "core.unit",
    "core.journey_event_type",
)
EMPTY_REFERENCE_TABLES = ("core.unit_conversion", "fin.cost_category")
REFERENCE_TABLES = SEEDED_TABLES + EMPTY_REFERENCE_TABLES

# kind -> query returning (key, definition text)
_QUERIES: dict[str, str] = {
    "relation": """
        SELECT n.nspname || '.' || c.relname,
               concat_ws('|', c.relkind, c.relpersistence, c.relispartition,
                         pg_get_expr(c.relpartbound, c.oid), pg_get_partkeydef(c.oid),
                         c.reloptions::text, c.relrowsecurity, c.relforcerowsecurity, c.relreplident,
                         c.relacl::text, obj_description(c.oid, 'pg_class'))
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN __SCHEMAS__ AND c.relkind IN ('r', 'p', 'm', 'f', 'v')""",
    "sequence": """
        SELECT n.nspname || '.' || c.relname,
               concat_ws('|', format_type(s.seqtypid, NULL), s.seqstart, s.seqincrement, s.seqmax,
                         s.seqmin, s.seqcache, s.seqcycle, c.relpersistence, c.relacl::text,
                         obj_description(c.oid, 'pg_class'))
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_sequence s ON s.seqrelid = c.oid
        WHERE n.nspname IN __SCHEMAS__""",
    "column": """
        SELECT n.nspname || '.' || c.relname || '.' || a.attname,
               concat_ws('|', format_type(a.atttypid, a.atttypmod), a.attnotnull, a.attidentity,
                         a.attgenerated, pg_get_expr(d.adbin, d.adrelid),
                         col_description(c.oid, a.attnum), a.attstattarget, a.attstorage,
                         a.attcollation::regcollation, a.attacl::text)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
        WHERE n.nspname IN __SCHEMAS__ AND c.relkind IN ('r', 'p', 'f', 'v')""",
    "column_order": """
        SELECT n.nspname || '.' || c.relname,
               string_agg(a.attname, ',' ORDER BY a.attnum)
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE n.nspname IN __SCHEMAS__ AND c.relkind IN ('r', 'p', 'f')
        GROUP BY 1""",
    "constraint": """
        SELECT n.nspname || '.' || c.relname || '.' || k.conname,
               concat_ws('|', pg_get_constraintdef(k.oid), k.convalidated, k.condeferrable,
                         k.condeferred, obj_description(k.oid, 'pg_constraint'))
        FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN __SCHEMAS__""",
    "index": """
        SELECT n.nspname || '.' || t.relname || '.' || c.relname,
               concat_ws('|', pg_get_indexdef(i.indexrelid), i.indisvalid, i.indisready,
                         c.reloptions::text, obj_description(c.oid, 'pg_class'))
        FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
        JOIN pg_class t ON t.oid = i.indrelid JOIN pg_namespace n ON n.oid = t.relnamespace
        WHERE n.nspname IN __SCHEMAS__""",
    "view": """
        SELECT n.nspname || '.' || c.relname,
               concat_ws('|', pg_get_viewdef(c.oid), c.reloptions::text, c.relacl::text,
                         obj_description(c.oid, 'pg_class'))
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN __SCHEMAS__ AND c.relkind IN ('v', 'm')""",
    "function": """
        SELECT p.oid::regprocedure::text,
               concat_ws('|', pg_get_functiondef(p.oid), p.proacl::text,
                         obj_description(p.oid, 'pg_proc'))
        FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname IN __SCHEMAS__""",
    "trigger": """
        SELECT n.nspname || '.' || c.relname || '.' || t.tgname,
               concat_ws('|', pg_get_triggerdef(t.oid), t.tgenabled, t.tgparentid <> 0)
        FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN __SCHEMAS__ AND NOT t.tgisinternal""",
    "internal_trigger": """
        SELECT kn.nspname || '.' || kc.relname || '.' || k.conname || '.' || t.tgfoid::regproc::text || '.' || t.tgtype,
               concat_ws('|', t.tgrelid::regclass::text, t.tgenabled, t.tgdeferrable, t.tginitdeferred)
        FROM pg_trigger t JOIN pg_constraint k ON k.oid = t.tgconstraint
        JOIN pg_class kc ON kc.oid = k.conrelid JOIN pg_namespace kn ON kn.oid = kc.relnamespace
        WHERE kn.nspname IN __SCHEMAS__ AND t.tgisinternal""",
    "rule": """
        SELECT n.nspname || '.' || c.relname || '.' || r.rulename, pg_get_ruledef(r.oid)
        FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN __SCHEMAS__ AND r.rulename <> '_RETURN'""",
    "policy": """
        SELECT n.nspname || '.' || c.relname || '.' || p.polname,
               concat_ws('|', p.polcmd, p.polpermissive,
                         (SELECT string_agg(coalesce(r.rolname, 'public'), ',' ORDER BY coalesce(r.rolname, 'public'))
                          FROM unnest(p.polroles) AS u(oid) LEFT JOIN pg_roles r ON r.oid = u.oid),
                         pg_get_expr(p.polqual, p.polrelid), pg_get_expr(p.polwithcheck, p.polrelid))
        FROM pg_policy p JOIN pg_class c ON c.oid = p.polrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN __SCHEMAS__""",
    "statistics": """
        SELECT n.nspname || '.' || e.stxname, pg_get_statisticsobjdef(e.oid)
        FROM pg_statistic_ext e JOIN pg_namespace n ON n.oid = e.stxnamespace
        WHERE n.nspname IN __SCHEMAS__""",
    "type": """
        SELECT n.nspname || '.' || t.typname,
               concat_ws('|', t.typtype, format_type(t.typbasetype, t.typtypmod),
                         (SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder)
                          FROM pg_enum e WHERE e.enumtypid = t.oid))
        FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
        WHERE n.nspname IN __SCHEMAS__ AND t.typtype IN ('d', 'e', 'r')""",
    "schema": """
        SELECT nspname, concat_ws('|', nspacl::text, obj_description(oid, 'pg_namespace'))
        FROM pg_namespace WHERE nspname IN __SCHEMAS__""",
    # the optional extensions are not the schema's (the project's database image carries them in template1;
    # test_extensions_db.py covers them)
    "extension": "SELECT extname, extversion FROM pg_extension "
    "WHERE extname NOT IN ('timescaledb', 'vector', 'age')",
}


_QUERIES = {kind: query.replace("__SCHEMAS__", _SCHEMAS) for kind, query in _QUERIES.items()}


def snapshot(url: str) -> dict[tuple[str, str], str]:
    """Everything that defines the schemas, as {(kind, key): text}; plus the reference rows."""
    out: dict[tuple[str, str], str] = {}
    with psycopg.connect(url) as conn:
        conn.execute("SET search_path = pg_catalog")
        for kind, query in _QUERIES.items():
            for key, text_ in conn.execute(query).fetchall():  # type: ignore[arg-type]
                out[(kind, key)] = str(text_)
        for table in REFERENCE_TABLES:
            rows = conn.execute(
                f"SELECT coalesce(string_agg(r::text, E'\\n' ORDER BY r::text), '') FROM {table} r"  # type: ignore[arg-type]  # noqa: S608
            ).fetchone()
            assert rows is not None
            out[("reference_rows", table)] = rows[0]
    return out


def libpq_url(sqlalchemy_url: str) -> str:
    """postgresql+psycopg://... -> postgresql://... for psycopg.connect."""
    return sqlalchemy_url.replace("postgresql+psycopg://", "postgresql://", 1)


def build_draft_database(url: str) -> None:
    """Build the draft in an empty database (the file has its own BEGIN / COMMIT)."""
    with psycopg.connect(libpq_url(url), autocommit=True) as conn:
        conn.execute("SET timezone = 'UTC'")
        conn.execute("SET datestyle = 'ISO, MDY'")
        conn.execute(DRAFT.read_text(encoding="utf-8"))  # type: ignore[arg-type]


def compare(
    expected: dict[tuple[str, str], str], actual: dict[tuple[str, str], str]
) -> list[tuple[str, str]]:
    """Every (kind, key) whose text differs, or that only one side has, sorted."""
    keys = set(expected) | set(actual)
    return sorted(k for k in keys if expected.get(k) != actual.get(k))


# ---- the allowlist: differences between a migrated database and the draft that are meant --------------

# The ingest service's objects (the baseline's ingest-control, parity, full-compare and job-control parts): the
# draft has none of them.
INGEST_TABLES = (
    "landing.full_compare_seen",
    "landing.full_compare_state",
    "landing.ingest_checkpoint",
    "landing.ingest_job",
    "landing.ingest_job_batch",
    "landing.ingest_job_control",
    "landing.parity_diff",
    "landing.parity_pair",
    "landing.parity_run",
    "landing.parity_slice",
    "landing.shadow_record",
)
INGEST_SEQUENCES = (
    "landing.ingest_job_control_control_id_seq",
    "landing.ingest_job_job_id_seq",
    "landing.parity_diff_parity_diff_id_seq",
    "landing.parity_run_parity_id_seq",
)
INGEST_FUNCTIONS = (
    "landing.empty_payload_hash()",
    "landing.full_compare_candidates(bigint,smallint,text,timestamp with time zone)",
    "landing.full_compare_sweep(bigint,smallint,text,bigint,timestamp with time zone,text,integer,numeric,bigint)",
    "landing.ingest_job_refuse_attempt_edit()",
    "landing.ingest_job_refuse_reopen()",
    "landing.ingest_job_refuse_unearned_success()",
    "landing.parity_close_with_job()",
    "landing.parity_refuse_closed_edit()",
    "landing.parity_refuse_purged_shadow()",
    "landing.purge_full_compare_seen(integer,bigint,text)",
    "landing.purge_parity_pairs(integer,bigint,text)",
    "landing.refuse_delete()",
    "landing.refuse_update()",
    "landing.shadow_partition_ensure(bigint)",
    "landing.shadow_purge_begin(interval,bigint)",
    "landing.shadow_purge_finish(bigint)",
)
INGEST_VIEWS = ("landing.v_ingest_status",)
# landing.load_batch's partial indexes for the feed-health view: not in the draft, kept on purpose.
EXTRA_INDEXES = (
    "landing.load_batch.load_batch_failed_idx",
    "landing.load_batch.load_batch_last_success_idx",
    "landing.load_batch.load_batch_running_idx",
)
# Reject dedupe: an ingest-service index on landing.rejected_row, not in the draft, kept on purpose.
REJECT_DEDUPE_INDEXES = ("landing.rejected_row.rejected_row_open_key_idx",)
# The two views the migration changes on purpose. The draft's CREATE VIEW text with these substitutions,
# (old text, new text, how many times old occurs), is what the migrated view must equal. Not allowlisted:
# any other change to either view fails the comparison.
CHANGED_VIEWS: dict[str, tuple[tuple[str, str, int], ...]] = {
    # the draft already skips backfills in the failure count; the only difference is the form of the
    # started_at condition (an index condition, see the comment in the migration)
    "landing.v_feed_health": (
        (
            "AND (ls.started_at IS NULL OR b.started_at > ls.started_at)) cf ON true",
            "AND b.started_at > COALESCE(ls.started_at, '-infinity'::timestamptz)) cf ON true",
            1,
        ),
    ),
    # only tables partitioned by RANGE (year partitions): landing.shadow_record is partitioned by LIST
    "core.v_partition_horizon": (
        (
            "JOIN pg_class p ON p.oid = i.inhparent\n",
            "JOIN pg_class p ON p.oid = i.inhparent\n  JOIN pg_partitioned_table ppt ON ppt.partrelid = p.oid\n",
            1,
        ),
        (
            "AND p.relkind = 'p' AND c.relname ~",
            "AND p.relkind = 'p' AND ppt.partstrat = 'r' AND c.relname ~",
            1,
        ),
        (
            "WHERE pn.nspname IN ('core', 'landing')\n  GROUP BY",
            "WHERE pn.nspname IN ('core', 'landing') AND pt.partstrat = 'r'\n  GROUP BY",
            1,
        ),
    ),
}
# queued_xid is added at the end of the table; the draft has it in the middle.
COLUMN_ORDER_TABLES = ("summary.rebuild_queue",)

_Matcher = Callable[[str, str], bool]


def _allowlist() -> dict[str, tuple[_Matcher, str]]:
    rules: dict[str, tuple[_Matcher, str]] = {}

    def of_table(table: str) -> _Matcher:
        def match(kind: str, key: str) -> bool:
            if kind in ("relation", "column_order"):
                return key == table
            if kind in (
                "column",
                "constraint",
                "index",
                "trigger",
                "internal_trigger",
                "rule",
                "policy",
            ):
                return key.startswith(table + ".")
            return False

        return match

    for table in INGEST_TABLES:
        rules[f"ingest table {table}"] = (of_table(table), "ingest service, not in the draft")
    for seq in INGEST_SEQUENCES:
        rules[f"ingest sequence {seq}"] = (
            lambda kind, key, s=seq: kind == "sequence" and key == s,
            "ingest service, not in the draft",
        )
    for fn in INGEST_FUNCTIONS:
        rules[f"ingest function {fn}"] = (
            lambda kind, key, f=fn: kind == "function" and key == f,
            "ingest service, not in the draft",
        )
    for view in INGEST_VIEWS:
        rules[f"ingest view {view}"] = (
            lambda kind, key, v=view: (
                kind in ("view", "relation", "column") and (key == v or key.startswith(v + "."))
            ),
            "ingest service, not in the draft",
        )
    for idx in EXTRA_INDEXES:
        rules[f"extra index {idx}"] = (
            lambda kind, key, i=idx: kind == "index" and key == i,
            "kept on purpose (feed-health indexes)",
        )
    for idx in REJECT_DEDUPE_INDEXES:
        rules[f"reject dedupe index {idx}"] = (
            lambda kind, key, i=idx: kind == "index" and key == i,
            "kept on purpose (reject dedupe, an ingest-service index)",
        )
    for table in COLUMN_ORDER_TABLES:
        rules[f"column order {table}"] = (
            lambda kind, key, t=table: kind == "column_order" and key == t,
            "queued_xid added at the end of the table",
        )
    return rules


def unexpected(diffs: list[tuple[str, str]]) -> tuple[list[tuple[str, str]], list[str]]:
    """(differences that no allowlist rule explains, rules that explain no difference)."""
    rules = _allowlist()
    used: set[str] = set()
    left: list[tuple[str, str]] = []
    for kind, key in diffs:
        hit = [name for name, (match, _why) in rules.items() if match(kind, key)]
        used.update(hit)
        if not hit:
            left.append((kind, key))
    return left, sorted(set(rules) - used)


def _draft_view_ddl(name: str) -> str:
    """The draft's CREATE VIEW statement of ``name``, without the final semicolon."""
    text_ = DRAFT.read_text(encoding="utf-8")
    start = text_.index(f"CREATE VIEW {name} AS\n")
    return text_[start : text_.index(";\n", start)]


def changed_view_ddl(name: str) -> str:
    """The draft's view text with the substitutions of CHANGED_VIEWS; each must match exactly as often as stated."""
    ddl = _draft_view_ddl(name)
    for old, new, count in CHANGED_VIEWS[name]:
        found = ddl.count(old)
        assert found == count, f"{name}: {old!r} occurs {found} times, expected {count}"
        ddl = ddl.replace(old, new)
    return ddl


def with_changed_views(
    draft_url: str, draft: dict[tuple[str, str], str]
) -> dict[tuple[str, str], str]:
    """The draft's snapshot with the two changed views replaced by what the migration must produce: the
    substituted draft DDL is created over the view in the draft database inside a transaction that is rolled
    back, and read back with the snapshot's own view query."""
    expected = dict(draft)
    view_query = (
        "SELECT concat_ws('|', pg_get_viewdef(c.oid), c.reloptions::text, c.relacl::text, "
        "obj_description(c.oid, 'pg_class')) FROM pg_class c WHERE c.oid = CAST(%s AS regclass)"
    )
    with psycopg.connect(libpq_url(draft_url)) as conn:
        for name in CHANGED_VIEWS:
            conn.execute("SET LOCAL search_path = pg_catalog")
            ddl = changed_view_ddl(name).replace("CREATE VIEW", "CREATE OR REPLACE VIEW", 1)
            conn.execute(ddl)  # type: ignore[arg-type]
            row = conn.execute(view_query, (name,)).fetchone()  # type: ignore[arg-type]
            assert row is not None
            assert row[0] != draft[("view", name)], f"{name}: the substitutions change nothing"
            expected[("view", name)] = str(row[0])
            conn.rollback()
    return expected
