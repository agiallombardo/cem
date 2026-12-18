"""The optional extensions: which are chosen, and what a server that lacks one is told."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy.exc import IntegrityError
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


def test_names_are_case_insensitive_and_an_empty_name_is_refused() -> None:
    assert [e.name for e in extensions.choose(["Vector", " AGE "])] == ["vector", "age"]
    with pytest.raises(ValueError, match="empty extension name"):
        extensions.choose([""])
    with pytest.raises(ValueError, match="empty extension name"):
        extensions.choose(["vector", "  "])


def test_an_unreadable_preload_setting_skips_the_preload_check_only() -> None:
    wanted = extensions.choose([])
    # None = the role may not read shared_preload_libraries: a missing package is still named, a missing preload is not
    found = extensions.problems(wanted, {"timescaledb", "age"}, None)
    assert [f.split(":")[0] for f in found] == ["vector"]


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def __iter__(self) -> Any:
        return iter(self._rows)

    def first(self) -> Any:
        return self._rows[0] if self._rows else None


class _Conn:
    """What ``enable`` asks of the server, for a role that may not read shared_preload_libraries (no pg_settings row)."""

    def __init__(self, log: list[str]) -> None:
        self.log = log

    async def __aenter__(self) -> _Conn:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def execute(self, statement: Any, params: Any = None) -> _Result:
        sql = str(statement)
        self.log.append(sql)
        if "pg_available_extensions" in sql:
            return _Result([("timescaledb",), ("vector",), ("age",)])
        return _Result([])  # pg_extension: none yet; pg_settings: no row (not readable)

    async def rollback(self) -> None:
        return None


class _Engine:
    def __init__(self) -> None:
        self.log: list[str] = []

    def connect(self) -> _Conn:
        return _Conn(self.log)

    begin = connect


@pytest.mark.asyncio
async def test_a_role_that_cannot_read_the_preload_setting_is_not_refused_up_front() -> None:
    engine = _Engine()
    done = await extensions.enable(engine, extensions.choose(["timescaledb", "vector"]))  # type: ignore[arg-type]
    assert done == [("timescaledb", True), ("vector", True)]
    assert not any("current_setting" in q for q in engine.log)
    assert [q for q in engine.log if q.startswith("CREATE EXTENSION")] == [
        "CREATE EXTENSION IF NOT EXISTS timescaledb SCHEMA public",
        "CREATE EXTENSION IF NOT EXISTS vector SCHEMA public",
    ]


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


class _Orig(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__(sqlstate)
        self.sqlstate = sqlstate


class _RacingConn(_Conn):
    """The first ``fails`` CREATE EXTENSION statements lose a race with a concurrent run (unique violation 23505); after the
    first loss the extension exists, as a concurrent creator left it."""

    def __init__(self, engine: _RacingEngine) -> None:
        super().__init__(engine.log)
        self.engine = engine

    async def execute(self, statement: Any, params: Any = None) -> _Result:
        sql = str(statement)
        if sql.startswith("CREATE EXTENSION") and self.engine.lost < self.engine.fails:
            self.engine.lost += 1
            self.log.append(sql)
            raise IntegrityError(sql, {}, _Orig(self.engine.sqlstate))
        if "pg_extension" in sql and self.engine.lost and self.engine.visible:
            return _Result([("vector",)])  # the concurrent run created it
        return await super().execute(statement, params)


class _RacingEngine(_Engine):
    def __init__(self, fails: int, sqlstate: str = "23505", visible: bool = True) -> None:
        super().__init__()
        self.fails, self.lost, self.sqlstate, self.visible = fails, 0, sqlstate, visible

    def connect(self) -> _RacingConn:  # type: ignore[override]
        return _RacingConn(self)

    begin = connect  # type: ignore[assignment]


async def test_a_lost_create_race_is_repeated_once_and_reports_already_enabled() -> None:
    engine = _RacingEngine(fails=1)
    done = await extensions.enable(engine, extensions.choose(["vector"]))  # type: ignore[arg-type]
    assert done == [("vector", False)]
    assert engine.lost == 1


async def test_a_second_lost_race_and_any_other_database_error_are_raised() -> None:
    with pytest.raises(IntegrityError):
        await extensions.enable(
            _RacingEngine(fails=2, visible=False), extensions.choose(["vector"])
        )  # type: ignore[arg-type]
    with pytest.raises(IntegrityError):
        await extensions.enable(
            _RacingEngine(fails=1, sqlstate="23503"), extensions.choose(["vector"])
        )  # type: ignore[arg-type]
