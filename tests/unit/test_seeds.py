"""The example seed pack and ``cem db seed example``: what the pack is and how the command reads it."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from cem import cli
from cem.db import seeds

runner = CliRunner()


def test_the_pack_is_a_set_of_ordered_idempotent_example_files() -> None:
    files = seeds.pack_files()
    assert [f.name for f in files] == sorted(f.name for f in files)
    assert len(files) >= 3
    for f in files:
        text = f.read_text(encoding="utf-8")
        assert text.startswith("-- EXAMPLE seed data"), f.name
        inserts = len(re.findall(r"^INSERT INTO", text, flags=re.M))
        assert inserts >= 1, f.name
        # every INSERT is idempotent: it ends in ON CONFLICT ... DO NOTHING
        assert len(re.findall(r"ON CONFLICT[^;]*DO NOTHING;", text)) == inserts, f.name
        assert "BEGIN" not in text and "COMMIT" not in text, (
            f.name
        )  # the command owns the transaction


def test_print_emits_the_pack_and_touches_no_database(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*a: Any, **k: Any) -> Any:
        raise AssertionError("--print must not connect")

    monkeypatch.setattr(cli, "_setup", boom)
    monkeypatch.setattr(cli, "_with_engine", boom)
    r = runner.invoke(cli.app, ["db", "seed", "example", "--print"])
    assert r.exit_code == 0, r.output
    assert r.output == seeds.pack_sql()
    assert "INSERT INTO core.team_function" in r.output
    assert "INSERT INTO fin.cost_category" in r.output


def test_a_missing_pack_exits_2_and_names_no_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(seeds, "EXAMPLE_DIR", tmp_path)
    r = runner.invoke(cli.app, ["db", "seed", "example", "--print"])
    assert r.exit_code == 2
    assert "error: seed_pack_not_found" in r.output
    assert str(tmp_path) not in r.output


def test_the_command_applies_the_pack_with_a_cli_actor_and_reports_the_file_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, Any] = {}

    async def fake_apply(engine: Any, actor: str, directory: Path | None = None) -> int:
        seen["actor"] = actor
        return 3

    monkeypatch.setattr(seeds, "apply", fake_apply)
    monkeypatch.setattr(cli, "_setup", lambda *a, **k: object())
    monkeypatch.setattr(cli, "_with_engine", lambda settings, fn: _run(fn))
    r = runner.invoke(cli.app, ["db", "seed", "example", "--actor", "alice"])
    assert r.exit_code == 0, r.output
    assert r.output.splitlines() == ["example: 3 files applied"]
    assert seen["actor"] == "cli/alice"


def test_a_bad_actor_exits_2_before_anything_connects(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*a: Any, **k: Any) -> Any:
        raise AssertionError("must not connect")

    monkeypatch.setattr(cli, "_setup", boom)
    r = runner.invoke(cli.app, ["db", "seed", "example", "--actor", "  "])
    assert r.exit_code == 2
    assert "invalid_actor" in r.output


def _run(fn: Any) -> Any:
    import asyncio

    return asyncio.run(fn(object()))


def test_the_printed_script_is_one_utc_transaction_with_an_actor(tmp_path: Path) -> None:
    (tmp_path / "010_x.sql").write_text(
        "INSERT INTO core.team_function (code, name) VALUES ('a', 'A');\n"
    )
    sql = seeds.pack_sql(tmp_path)
    lines = sql.splitlines()
    assert lines[0] == "BEGIN;" and lines[-1] == "COMMIT;"
    assert "SET LOCAL TimeZone = 'UTC';" in lines
    assert "SET LOCAL DateStyle = 'ISO, MDY';" in lines
    assert "SELECT set_config('cem.actor', 'cli/psql', true);" in lines
    assert lines.index("SET LOCAL TimeZone = 'UTC';") < lines.index("-- 010_x.sql")
    assert "set_config('cem.actor', 'o''x', true)" in seeds.pack_sql(tmp_path, actor="o'x")


def test_pack_body_has_no_transaction_wrapper(tmp_path: Path) -> None:
    (tmp_path / "010_x.sql").write_text("SELECT 1;\n")
    body = seeds.pack_body(tmp_path)
    assert "BEGIN" not in body and "COMMIT" not in body and "-- 010_x.sql" in body
    assert seeds.pack_sql(tmp_path).endswith(f"{body}\nCOMMIT;\n")


def test_a_file_without_a_trailing_semicolon_does_not_run_into_commit(tmp_path: Path) -> None:
    (tmp_path / "010_x.sql").write_text("SELECT 1")
    (tmp_path / "020_y.sql").write_text("SELECT 2 -- no newline, no semicolon")
    sql = seeds.pack_sql(tmp_path)
    assert "SELECT 1\n;\n" in sql
    assert "SELECT 2 -- no newline, no semicolon\n;\n" in sql
    assert sql.splitlines()[-1] == "COMMIT;" and sql.splitlines()[-3] == ";"


def test_print_uses_the_given_actor(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    (tmp_path / "010_x.sql").write_text("SELECT 1;\n")
    monkeypatch.setattr(seeds, "EXAMPLE_DIR", tmp_path)
    r = runner.invoke(cli.app, ["db", "seed", "example", "--print", "--actor", "alice"])
    assert r.exit_code == 0, r.output
    assert "set_config('cem.actor', 'cli/alice', true)" in r.output
    r = runner.invoke(cli.app, ["db", "seed", "example", "--print"])
    assert "set_config('cem.actor', 'cli/psql', true)" in r.output
