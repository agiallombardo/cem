"""Baseline: the whole hub schema, from migrations/sql/0001_baseline.sql.

The file is the reviewed hub schema (design doc docs/superpowers/specs/2026-11-27-cem-schema-design.md,
revision 6), copied from docs/superpowers/specs/2026-11-27-cem-schema-draft.sql on 2026-11-28. The
draft has moved on since (cut-over windows); per the owner (2026-11-28) those changes ship as a later
migration once approved, never by editing this file. It is executed as raw SQL through the DBAPI connection (psycopg runs a parameterless multi-statement
string with the simple query protocol, so the $$ function bodies and '%' in messages are safe).

The file wraps itself in BEGIN; ... COMMIT;. Alembic already owns the transaction, so those two
outer lines are dropped at run time (the file on disk stays a pure copy): a failure anywhere
rolls back the entire baseline together with the version stamp.

Revision ID: 0001
Revises:
"""

import re
from collections.abc import Sequence
from pathlib import Path

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0001_baseline.sql"


def _baseline_sql() -> str:
    sql = SQL_FILE.read_text(encoding="utf-8")
    sql = re.sub(r"(?m)^BEGIN;[ \t]*$", "", sql, count=1)
    head, sep, tail = sql.rpartition("COMMIT;")
    return head + tail if sep and not tail.strip() else sql


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(_baseline_sql())


def downgrade() -> None:
    raise NotImplementedError("the baseline is never rolled back: nothing is dropped")
