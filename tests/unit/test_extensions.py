"""The optional extensions: which are chosen, and what a server that lacks one is told."""

from __future__ import annotations

from typing import Any

import pytest
from typer.testing import CliRunner

from cem import cli
from cem.db import extensions

runner = CliRunner()


def test_no_name_means_all_three_in_install_order() -> None:
    assert [e.name for e in extensions.choose([])] == ["timescaledb", "vector", "age"]
    assert [e.name for e in extensions.choose(["age", "vector", "age"])] == ["vector", "age"]


def test_an_unknown_name_is_refused_and_named() -> None:
    with pytest.raises(ValueError, match="unknown extension postgis"):
        extensions.choose(["postgis"])


def test_a_missing_extension_and_a_missing_preload_are_named_one_by_one() -> None:
    wanted = extensions.choose([])
    assert extensions.problems(wanted, {"timescaledb", "vector", "age"}, {"timescaledb"}) == []
    found = extensions.problems(wanted, {"timescaledb", "age"}, set())
    assert len(found) == 2
    assert found[0].startswith("timescaledb: not in shared_preload_libraries")
    assert found[1].startswith("vector: not available on this server")
    assert "azure.extensions" in found[1]


def test_the_cli_exits_2_and_names_the_unknown_extension(monkeypatch: pytest.MonkeyPatch) -> None:
    r = runner.invoke(cli.app, ["db", "extensions", "enable", "postgis"])
    assert r.exit_code == 2
    assert "error: invalid_input: unknown extension postgis" in r.output


def test_the_cli_reports_what_the_server_is_missing_and_exits_2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def refuse(engine: Any, wanted: Any) -> Any:
        raise extensions.ExtensionsUnavailableError("vector: not available on this server")

    monkeypatch.setattr(extensions, "enable", refuse)
    monkeypatch.setattr(cli, "_setup", lambda *a, **k: object())
    monkeypatch.setattr(cli, "_with_engine", lambda settings, fn: _run(fn))
    r = runner.invoke(cli.app, ["db", "extensions", "enable", "vector"])
    assert r.exit_code == 2
    assert "error: extension_unavailable: vector: not available on this server" in r.output


def test_the_cli_prints_one_line_per_extension(monkeypatch: pytest.MonkeyPatch) -> None:
    async def done(engine: Any, wanted: Any) -> Any:
        return [("timescaledb", True), ("vector", False)]

    monkeypatch.setattr(extensions, "enable", done)
    monkeypatch.setattr(cli, "_setup", lambda *a, **k: object())
    monkeypatch.setattr(cli, "_with_engine", lambda settings, fn: _run(fn))
    r = runner.invoke(cli.app, ["db", "extensions", "enable", "timescaledb", "vector"])
    assert r.exit_code == 0, r.output
    assert r.output.splitlines() == ["timescaledb: enabled", "vector: already enabled"]


def _run(fn: Any) -> Any:
    import asyncio

    return asyncio.run(fn(object()))
