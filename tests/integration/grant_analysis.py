"""What a role needs, besides the privileges on the table it writes, for the triggers of that table to run.

Every trigger and every function a trigger calls runs with the CALLER's rights (no function here is SECURITY DEFINER),
so a least-privilege writer needs USAGE on every schema and the table rights of every relation the triggers touch.
``needs`` derives that from the catalog instead of sampling statements:

* the triggers of the table (non-internal: the foreign-key triggers run as the owner of the table they check),
* the functions they call, transitively: every ``schema.name`` in a function body (comments removed; the text of the
  EXECUTE format strings counts, so dynamic SQL is covered) that is a function of the four schemas is followed,
* the relations those bodies name, with the verb in front of the name (INSERT INTO, UPDATE, DELETE FROM, LOCK TABLE:
  a write; anything else: a read), and the schema of every relation and function a body names (USAGE),
* a relation that is written adds its own triggers (so the deferred ``cutover_refresh_at_commit`` of
  ``core.cutover_refresh_xact`` is reached through ``core.cutover_refresh_request``),
* a VIEW the caller reads is checked with the caller's rights, but its base tables with the owner's: only the functions the
  view's definition calls are followed, not its tables.

The result is an upper bound (a name in a RAISE text counts, and a branch the statement never takes counts), kept as
EDGES (function or table -> relation or schema), taken at 0006 and at head. A relation that a NEW edge reaches is what 0007
can add to the needs of a writer: comparing edges, not names, keeps a relation that an unchanged name still reached at 0006
(``core.queue_rebuild`` named ``core.ticket`` for another table's branch) from hiding a new path to it. ``tests/integration/test_upgrade_rev10_grants_db.py`` demands that every relation and
schema of that difference is either in a documented README group of that writer or in a commented exclusion.
"""

from __future__ import annotations

import dataclasses
import re
from dataclasses import dataclass, field
from typing import Any

import psycopg

SCHEMAS = ("core", "fin", "landing", "summary")
_NAME = re.compile(r"\b(core|fin|landing|summary)\.([a-z_][a-z0-9_]*)\b")
_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)
_VERBS = (
    ("INSERT", re.compile(r"insert\s+into\s+$", re.I)),
    ("UPDATE", re.compile(r"\bupdate\s+(only\s+)?$", re.I)),
    ("DELETE", re.compile(r"delete\s+from\s+(only\s+)?$", re.I)),
    ("LOCK", re.compile(r"lock\s+(table\s+)?(only\s+)?([\w.]+\s*,\s*)*$", re.I)),
)


@dataclass
class Needs:
    """What the triggers of one table touch: relation -> verbs (READ, INSERT, UPDATE, DELETE, LOCK); schemas for USAGE."""

    relations: dict[str, set[str]] = field(default_factory=dict)
    schemas: set[str] = field(default_factory=set)
    functions: set[str] = field(default_factory=set)
    edges: set[tuple[str, str]] = field(default_factory=set)  # (function, relation or "schema <s>")

    def names(self) -> set[str]:
        return set(self.relations) | {f"schema {s}" for s in self.schemas}


def _verbs_before(body: str, start: int) -> set[str]:
    before = body[max(0, start - 60) : start]
    found = {verb for verb, pattern in _VERBS if pattern.search(before)}
    return found or {"READ"}


@dataclass
class Catalog:
    """Functions, relations and view definitions of the four schemas, read once."""

    functions: dict[str, str]  # 'schema.name' -> bodies (overloads together)
    kinds: dict[str, str]  # 'schema.name' -> relkind
    views: dict[str, str]  # view -> definition
    triggers: dict[str, list[str]]  # table -> trigger functions (non-internal triggers)

    @classmethod
    def read(cls, conn: psycopg.Connection[Any]) -> Catalog:
        functions: dict[str, str] = {}
        for name, body in conn.execute(  # type: ignore[call-overload]
            "SELECT n.nspname || '.' || p.proname, p.prosrc FROM pg_proc p "
            "JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = ANY(%s) AND p.prokind = 'f'",
            (list(SCHEMAS),),
        ):
            functions[name] = functions.get(name, "") + "\n" + (body or "")
        kinds = {
            f"{n}.{r}": k
            for n, r, k in conn.execute(  # type: ignore[call-overload]
                "SELECT n.nspname, c.relname, c.relkind FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = ANY(%s) AND c.relkind IN ('r', 'p', 'v', 'm')",
                (list(SCHEMAS),),
            )
        }
        views = {
            f"{n}.{r}": d or ""
            for n, r, d in conn.execute(  # type: ignore[call-overload]
                "SELECT n.nspname, c.relname, pg_get_viewdef(c.oid) FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = ANY(%s) AND c.relkind IN ('v', 'm')",
                (list(SCHEMAS),),
            )
        }
        triggers: dict[str, list[str]] = {}
        for table, fn_schema, fn in conn.execute(  # type: ignore[call-overload]
            "SELECT tn.nspname || '.' || tc.relname, pn.nspname, p.proname FROM pg_trigger t "
            "JOIN pg_class tc ON tc.oid = t.tgrelid JOIN pg_namespace tn ON tn.oid = tc.relnamespace "
            "JOIN pg_proc p ON p.oid = t.tgfoid JOIN pg_namespace pn ON pn.oid = p.pronamespace "
            "WHERE tn.nspname = ANY(%s) AND NOT t.tgisinternal",
            (list(SCHEMAS),),
        ):
            triggers.setdefault(table, []).append(f"{fn_schema}.{fn}")
        return cls(functions, kinds, views, triggers)

    def base_tables(self) -> list[str]:
        return sorted(n for n, k in self.kinds.items() if k in ("r", "p"))


def needs(cat: Catalog, table: str) -> Needs:
    """Everything the triggers of ``table`` touch (see the module text). ``table`` itself is listed when its own
    triggers read or write it (a writer needs those rights on it as well)."""
    functions, kinds, views = cat.functions, cat.kinds, cat.views
    out = Needs()
    seen_functions: set[str] = set()
    seen_tables: set[str] = {table}

    def touch(src: str, name: str, schema: str, verbs: set[str] | None) -> None:
        out.schemas.add(schema)
        out.edges.add((src, f"schema {schema}"))
        if verbs is not None:
            out.relations.setdefault(name, set()).update(verbs)
            out.edges.add((src, name))

    def visit_body(src: str, body: str) -> None:
        text = _COMMENTS.sub(" ", body)
        for match in _NAME.finditer(text):
            schema, name = match.group(1), f"{match.group(1)}.{match.group(2)}"
            if name in functions:
                touch(src, name, schema, None)
                out.edges.add((src, name))
                visit_function(name)
            elif name in kinds:
                verbs = _verbs_before(text, match.start())
                touch(src, name, schema, verbs)
                if kinds[name] in ("v", "m"):
                    for fn in _NAME.finditer(views[name]):
                        fname = f"{fn.group(1)}.{fn.group(2)}"
                        if fname in functions:
                            touch(name, fname, fn.group(1), None)
                            visit_function(fname)
                elif verbs - {"READ"}:
                    visit_table(name)

    def visit_function(name: str) -> None:
        if name in seen_functions:
            return
        seen_functions.add(name)
        out.functions.add(name)
        visit_body(name, functions[name])

    def visit_table(name: str) -> None:
        if name in seen_tables:
            return
        seen_tables.add(name)
        for fname in cat.triggers.get(name, []):
            # the trigger function itself is called by the executor (no EXECUTE or schema USAGE check on it)
            out.edges.add((name, fname))
            visit_function(fname)

    for fname in cat.triggers.get(table, []):
        out.edges.add((table, fname))
        visit_function(fname)
    return out


def new_needs(old: Catalog, head: Catalog) -> dict[str, set[str]]:
    """table -> relations and 'schema <s>' that a NEW edge reaches from the triggers of that table at head (see the module
    text). The table's own schema is left out: a writer has USAGE on it anyway."""
    result: dict[str, set[str]] = {}
    old_tables = set(old.base_tables())
    for table in head.base_tables():
        now = needs(head, table)
        before = needs(old, table).edges if table in old_tables else set()
        own = f"schema {table.split('.')[0]}"
        new = {dst for _src, dst in now.edges - before if dst in now.names()} - {own}
        if new:
            result[table] = new
    return result


QUEUE = "summary.rebuild_queue"


def queue_tables(cat: Catalog) -> set[str]:
    """Tables with a trigger that inserts into ``summary.rebuild_queue``, directly or through the functions it calls
    (whatever the trigger function is: ``core.queue_rebuild``, ``queue_ticket_rebuild``, ``cutover_refresh_at_commit``, ...).
    Only the functions are followed, not the triggers of the tables they write: a table counts for its own triggers."""
    found: set[str] = set()
    for table, functions in cat.triggers.items():
        alone = dataclasses.replace(cat, triggers={table: functions})
        if "INSERT" in needs(alone, table).relations.get(QUEUE, set()):
            found.add(table)
    return found
