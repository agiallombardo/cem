"""Baseline: the whole hub schema, from migrations/sql/0001_baseline.sql.

The file is the complete hub schema as plain, ordered DDL (schemas, functions, tables, views, indexes, constraints,
triggers) with the seed rows of the lookup tables. It replaces the nine migrations that came before it: no hub had been
deployed, so there is no upgrade path from them. Its revision id is b0001 on purpose: the old chain used 0001 to 0010, and a
database stamped with one of those ids must fail loudly ("Can't locate revision") instead of being taken for this chain. It creates only the contrib extensions pg_trgm and btree_gist;
TimescaleDB, pgvector and Apache AGE are optional (``cem db extensions enable``).

It is executed as raw SQL through the DBAPI connection (psycopg runs a parameterless multi-statement string with the
simple query protocol, so the $$ function bodies and '%' in messages are safe). The file holds no BEGIN / COMMIT and
no session-level SET: it runs in Alembic's transaction, so a failure anywhere rolls back the whole baseline together
with the version stamp.

Revision ID: b0001
Revises:
"""

from collections.abc import Sequence
from pathlib import Path

from alembic import op

revision: str = "b0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "0001_baseline.sql"


def upgrade() -> None:
    raw = op.get_bind().connection.driver_connection
    with raw.cursor() as cur:  # type: ignore[union-attr]
        cur.execute(SQL_FILE.read_text(encoding="utf-8"))


def downgrade() -> None:
    raise NotImplementedError("the baseline is never rolled back: nothing is dropped")
