"""Test helpers: the schema's column catalog (read from the migration SQL) and a small
renderer that turns a cube measure into the SQL aggregate it declares.

The renderer is not Cube: it covers only the measure shapes these models use.
"""

from __future__ import annotations

import re
from functools import cache
from pathlib import Path

import sqlglot
import yaml
from sqlglot import exp

ROOT = Path(__file__).resolve().parents[2]
CUBE_DIR = ROOT / "cube"
MODEL_DIR = CUBE_DIR / "model" / "cubes"
MIGRATIONS = sorted((ROOT / "migrations/sql").glob("000[1-8]_*.sql"))
ALIAS = "c"


def load_cubes() -> dict[str, dict]:
    cubes: dict[str, dict] = {}
    for path in sorted(MODEL_DIR.glob("*.yml")):
        for cube in yaml.safe_load(path.read_text())["cubes"]:
            assert cube["name"] not in cubes, f"duplicate cube {cube['name']}"
            cubes[cube["name"]] = cube
    return cubes


def members(cube: dict, kind: str) -> dict[str, dict]:
    items = cube.get(kind) or []
    named = {m["name"]: m for m in items}
    assert len(named) == len(items), f"duplicate {kind} name in {cube['name']}"
    return named


# --- DDL catalog --------------------------------------------------------------------------------
# The migrations applied in order, read as text: the last CREATE [OR REPLACE] of a name wins, a
# later DROP removes it, and a later ADD COLUMN extends a table.


@cache
def ddl() -> str:
    assert len(MIGRATIONS) == 8, f"expected migrations 0001..0008, found {MIGRATIONS}"
    return "\n".join(path.read_text() for path in MIGRATIONS)


def _definition(kinds: str, name: str) -> re.Match[str] | None:
    """The match of the statement that currently defines `name`, or None."""
    text = ddl()
    pattern = (
        rf"^(CREATE(?: OR REPLACE)?|DROP) ({kinds})(?: IF (?:NOT )?EXISTS)? "
        rf"{re.escape(name)}(?![\w.])"
    )
    found = list(re.finditer(pattern, text, re.M))
    if not found or found[-1].group(1) == "DROP":
        return None
    return found[-1]


def _statement(text: str, start: int) -> str:
    """Text from `start` to the first `;` outside parentheses, strings and comments."""
    depth, i, out = 0, start, []
    while i < len(text):
        if text.startswith("--", i):
            i = text.index("\n", i)
            continue
        ch = text[i]
        if ch == "'":
            end = text.index("'", i + 1)
            out.append(text[i : end + 1])
            i = end + 1
            continue
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if ch == ";" and depth == 0:
            return "".join(out)
        out.append(ch)
        i += 1
    raise ValueError("unterminated statement")


@cache
def columns(relation: str) -> tuple[str, ...]:
    """Output column names of a table or view, as the DDL defines it. KeyError if absent."""
    found = _definition("TABLE|VIEW", relation)
    if found is None:
        raise KeyError(f"{relation} is not defined by the migrations")
    statement = _statement(ddl(), found.start())
    if found.group(2) == "TABLE":
        added = re.findall(
            rf"^ALTER TABLE {re.escape(relation)} ADD COLUMN (?:IF NOT EXISTS )?(\w+)",
            ddl()[found.start() :],
            re.M,
        )
        return tuple(dict.fromkeys([*_table_columns(statement), *added]))
    tree = sqlglot.parse_one(statement, read="postgres")
    select = tree.expression
    while isinstance(select, exp.SetOperation):
        select = select.this
    sources = {t.alias_or_name: f"{t.db}.{t.name}" for t in select.find_all(exp.Table) if t.db}
    out: list[str] = []
    for item in select.expressions:
        if isinstance(item, exp.Column) and isinstance(item.this, exp.Star):
            out.extend(columns(sources[item.table]))
        else:
            assert item.alias_or_name and item.alias_or_name != "*", f"unnamed column in {relation}"
            out.append(item.alias_or_name)
    return tuple(out)


def _table_columns(statement: str) -> list[str]:
    body = statement[statement.index("(") + 1 : statement.rindex(")")]
    parts, depth, current = [], 0, ""
    for ch in re.sub(r"'[^']*'", "''", body):
        depth += {"(": 1, ")": -1}.get(ch, 0)
        if ch == "," and depth == 0:
            parts.append(current)
            current = ""
        else:
            current += ch
    parts.append(current)
    constraints = {"PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "EXCLUDE", "CONSTRAINT", "LIKE"}
    words = [p.split()[0] for p in parts if p.strip()]
    return [w for w in words if w.upper().split("(")[0] not in constraints]


# --- measure rendering --------------------------------------------------------------------------


def render_sql(cube: dict, text: str) -> str:
    """Expand `{CUBE}` and `{member}` references in a model SQL string."""
    measures, dimensions = members(cube, "measures"), members(cube, "dimensions")

    def expand(match: re.Match) -> str:
        name = match.group(1)
        if name == "CUBE":
            return ALIAS
        if name in measures:
            return f"({render_measure(cube, name)})"
        return f"({render_sql(cube, dimensions[name]['sql'])})"

    return re.sub(r"\{(\w+)\}", expand, str(text))


def render_measure(cube: dict, name: str) -> str:
    measure = members(cube, "measures")[name]
    kind = measure["type"]
    if kind == "number":
        return render_sql(cube, measure["sql"])
    if kind == "count":
        body = "count(*)"
    elif kind == "count_distinct":
        body = f"count(DISTINCT {render_sql(cube, measure['sql'])})"
    elif kind in ("sum", "min", "max"):
        body = f"{kind}({render_sql(cube, measure['sql'])})"
    else:
        raise ValueError(f"{cube['name']}.{name}: unsupported measure type {kind}")
    conditions = [f"({render_sql(cube, f['sql'])})" for f in measure.get("filters", [])]
    if conditions:
        body += f" FILTER (WHERE {' AND '.join(conditions)})"
    return body


def relation(cube: dict) -> str:
    """The one view a cube reads rows from (`sql_table`, or the FROM of its `SELECT * ... `)."""
    if "sql_table" in cube:
        return cube["sql_table"]
    select = sqlglot.parse_one(cube["sql"], read="postgres")
    assert [type(e) for e in select.expressions] == [exp.Star], (
        f"{cube['name']}: sql must be SELECT *"
    )
    source = select.find(exp.From).this
    return f"{source.db}.{source.name}"


def measure_query(cube: dict, names: list[str], where: str = "TRUE") -> str:
    selected = ", ".join(f"{render_measure(cube, n)} AS {n}" for n in names)
    source = cube["sql_table"] if "sql_table" in cube else f"({cube['sql']})"
    return f"SELECT {selected} FROM {source} AS {ALIAS} WHERE {where}"


# --- privileges ---------------------------------------------------------------------------------
# A view's own tables are checked against the view's owner. A function called from a view is not
# SECURITY DEFINER here, so what its body reads is checked against the querying role.

_NAME = r"(?:core|summary|landing|fin)\.\w+"


def _uncommented(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def _view_body(name: str) -> str | None:
    found = _definition("VIEW", name)
    return _statement(ddl(), found.start()) if found else None


def _function_body(name: str) -> str | None:
    found = _definition("FUNCTION", name)
    if found is None:
        return None
    body = re.compile(r"AS \$\$(.*?)\$\$", re.S).search(ddl(), found.end())
    return _uncommented(body.group(1)) if body else None


def _reads(sql: str) -> set[str]:
    return set(re.findall(rf"\b(?:FROM|JOIN)\s+({_NAME})\b(?!\s*\()", sql))


def _calls(sql: str) -> set[str]:
    return {
        name for name in re.findall(rf"\b({_NAME})\s*\(", sql) if _function_body(name) is not None
    }


def required_privileges(queried: set[str]) -> tuple[set[str], set[str]]:
    """(relations needing SELECT, schemas needing USAGE) for a role querying `queried`."""
    select, functions, seen = set(queried), set(), set()
    pending = list(queried)
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        function = _function_body(name)
        body = function if function is not None else _view_body(name)
        if body is None:  # a table
            continue
        if function is not None:
            functions.add(name)
            select |= _reads(body)  # read with the caller's own privileges
        pending.extend(_reads(body) | _calls(body))
    return select, {n.split(".")[0] for n in select | functions}
