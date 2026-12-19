"""Writes migrations/MANIFEST.sha256: one "<sha256>  <relative path>" line per migration file, sorted.

The files are migrations/sql/*.sql and migrations/versions/*.py (the Alembic revisions carry schema logic too,
some with inline SQL). Paths are relative to migrations/, and the format is that of `sha256sum`, so
`cd migrations && sha256sum -c MANIFEST.sha256` also checks it.
tests/unit/test_migration_manifest.py compares the files with the manifest. Run `make migration-manifest`
after adding a revision: new lines are added without a flag, but a line whose hash changed (a migration that may
already be applied was edited) is refused unless --force is given. Standard library only.
"""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
MANIFEST = MIGRATIONS_DIR / "MANIFEST.sha256"
PATTERNS = ("sql/*.sql", "versions/*.py")


def compute(base: Path = MIGRATIONS_DIR) -> dict[str, str]:
    """Relative path (posix) -> sha256 hex digest of the file's bytes, for every pinned migration file."""
    files = sorted(p for pattern in PATTERNS for p in base.glob(pattern))
    return {
        p.relative_to(base).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in files
    }


def render(hashes: dict[str, str]) -> str:
    return "".join(f"{digest}  {name}\n" for name, digest in sorted(hashes.items()))


def parse(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        digest, _, name = line.partition("  ")
        if name:
            out[name] = digest
    return out


def main(argv: list[str]) -> int:
    force = "--force" in argv
    hashes = compute()
    old = parse(MANIFEST.read_text(encoding="utf-8")) if MANIFEST.is_file() else {}
    changed = sorted(n for n in old.keys() & hashes.keys() if old[n] != hashes[n])
    if changed and not force:
        print(
            "refusing to rewrite the manifest: these shipped migration files differ from their pinned hash:\n  "
            + "\n  ".join(changed)
            + "\nA hub that applied the old text keeps the old schema; ship a new revision instead. If the edit is "
            "deliberate, run `uv run python scripts/migration_manifest.py --force` and say so in the commit message.",
            file=sys.stderr,
        )
        return 1
    MANIFEST.write_text(render(hashes), encoding="utf-8")
    print(f"wrote {MANIFEST} ({len(hashes)} files)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
