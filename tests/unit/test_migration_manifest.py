"""Pins the shipped migration SQL: an edit to an already-applied file must be a deliberate decision.

Alembic records only a revision id, so nothing else notices when `migrations/sql/00NN_*.sql` or `migrations/versions/00NN_*.py` (some carry inline SQL) is edited after a
hub has applied it: that hub keeps the old schema and a fresh one gets the new. migrations/sql/MANIFEST.sha256
holds the sha256 of every file.
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_MIGRATIONS = _ROOT / "migrations"
_MANIFEST = _MIGRATIONS / "MANIFEST.sha256"

_spec = importlib.util.spec_from_file_location(
    "migration_manifest", _ROOT / "scripts" / "migration_manifest.py"
)
assert _spec is not None and _spec.loader is not None
_gen = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_gen)

_POLICY = """
Policy: migrations/MANIFEST.sha256 pins every migrations/sql/*.sql and migrations/versions/*.py file.
  - A NEW revision adds a line: run `make migration-manifest` and commit the new line with the new file.
  - A CHANGED line for an existing file means a migration that may already be applied was edited. Do not just
    regenerate: a hub that applied the old text keeps the old schema. Ship a new revision that fixes forward
    instead, or, if the edit is deliberate (for example a comment fix agreed in review), regenerate with
    `uv run python scripts/migration_manifest.py --force` and say so in the commit message.
"""

_LINE = re.compile(r"^([0-9a-f]{64})  ((?:sql/\S+\.sql)|(?:versions/\S+\.py))$")


def _manifest() -> dict[str, str]:
    assert _MANIFEST.is_file(), f"{_MANIFEST} is missing.{_POLICY}"
    out: dict[str, str] = {}
    for n, line in enumerate(_MANIFEST.read_text(encoding="utf-8").splitlines(), 1):
        m = _LINE.match(line)
        assert m, (
            f"{_MANIFEST.name} line {n} is not '<sha256>  <sql/file.sql or versions/file.py>': {line!r}"
        )
        assert m.group(2) not in out, f"{_MANIFEST.name} lists {m.group(2)} twice"
        out[m.group(2)] = m.group(1)
    return out


def test_manifest_matches_the_migration_files() -> None:
    manifest = _manifest()
    actual = _gen.compute(_MIGRATIONS)
    assert actual, "no migration files found"
    problems = [
        f"edited: {n}" for n in sorted(manifest.keys() & actual.keys()) if manifest[n] != actual[n]
    ]
    problems += [f"not in the manifest: {n}" for n in sorted(actual.keys() - manifest.keys())]
    problems += [
        f"in the manifest but missing on disk: {n}" for n in sorted(manifest.keys() - actual.keys())
    ]
    assert not problems, "\n".join(problems) + "\n" + _POLICY


def test_manifest_is_sorted_and_canonical() -> None:
    assert _MANIFEST.read_text(encoding="utf-8") == _gen.render(_manifest()), (
        "MANIFEST.sha256 is not in canonical (sorted, 'sha256  name') form; run `make migration-manifest`."
    )
