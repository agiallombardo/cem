"""CLI behaviour with no database: exit codes, --json, choices, confirmations, alembic path."""

from __future__ import annotations

import asyncio
import errno
import json
import re
import socket
import ssl
from collections.abc import Iterator
from pathlib import Path
from typing import Any, get_args

import pytest
import typer
from sqlalchemy.exc import IntegrityError, OperationalError, ProgrammingError
from structlog.testing import capture_logs
from typer.testing import CliRunner

from cem import cli
from cem.config import get_settings
from cem.schemas import types as t
from tests.conftest import FakeConn, FakeEngine

runner = CliRunner()


class _Engine(FakeEngine):
    async def dispose(self) -> None:
        return None


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setenv("CEM_ENVIRONMENT", "dev")
    monkeypatch.setenv("CEM_LOG_LEVEL", "CRITICAL")
    monkeypatch.delenv("CEM_API_KEYS", raising=False)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def _use_engine(monkeypatch: pytest.MonkeyPatch, engine: _Engine) -> None:
    monkeypatch.setattr("cem.db.engine.create_engine", lambda _settings: engine)


T0 = "2026-11-20T12:00:00+00:00"
JOB = {
    "job_id": 3, "kind": "manual", "source_system": "sf", "entity": "account",
    "status": "queued", "control_request": None, "priority": 100, "requested_by": "cli/x",
    "start_watermark": None, "window_from": None, "window_to": None, "not_before": T0,
    "attempts": 0, "max_attempts": 5, "last_error": None, "created_at": T0, "started_at": None,
    "finished_at": None, "shadow_purged_at": None, "pages_done": None, "rows_done": None,
    "progress_watermark": None, "parity_id": 9,
}  # fmt: skip


def test_choice_enums_match_the_schema_literals() -> None:
    assert [m.value for m in cli.JobKindFilter] == list(get_args(t.JobKind))
    assert [m.value for m in cli.JobStatusFilter] == list(get_args(t.JobStatus))
    assert [m.value for m in cli.CompareModeOpt] == list(get_args(t.CompareMode))
    assert [m.value for m in cli.DiffKindOpt] == list(get_args(t.DiffKind))
    assert [m.value for m in cli.StartKind] == [
        k for k in get_args(t.RequestableJobKind) if k != "parity"
    ]


def test_database_unavailable_is_one_line_exit_3(monkeypatch: pytest.MonkeyPatch) -> None:
    boom = OperationalError("SELECT secret", {"p": "SECRET-PARAM"}, Exception("refused"))
    _use_engine(monkeypatch, _Engine(error=boom))
    r = runner.invoke(cli.app, ["ingest", "status"])
    assert r.exit_code == 3
    assert r.stderr.strip() == "error: database_unavailable: OperationalError"
    assert "SECRET" not in r.output


@pytest.mark.parametrize(
    "exc",
    [
        ConnectionRefusedError("refused to 10.0.0.1"),
        TimeoutError("timed out 10.0.0.1"),
        socket.gaierror(-2, "Name or service not known 10.0.0.1"),
        ssl.SSLError("certificate verify failed 10.0.0.1"),
        OSError(errno.ENETUNREACH, "Network is unreachable 10.0.0.1"),
    ],
)
def test_a_connection_oserror_is_also_exit_3(monkeypatch: pytest.MonkeyPatch, exc: OSError) -> None:
    _use_engine(monkeypatch, _Engine(error=exc))
    r = runner.invoke(cli.app, ["ingest", "jobs"])
    assert r.exit_code == 3 and "10.0.0.1" not in r.output
    assert f"database_unavailable: {type(exc).__name__}" in r.stderr


def test_another_oserror_is_not_a_database_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    """R5 minor: a full disk or a permission error on our own side is not 'retry later'."""
    for exc in (OSError(errno.ENOSPC, "No space left on device"), PermissionError("secret-path")):
        _use_engine(monkeypatch, _Engine(error=exc))
        with capture_logs() as events:
            r = runner.invoke(cli.app, ["ingest", "jobs"])
        assert r.exit_code == 1
        assert r.stderr.strip() == f"error: unexpected_error: {type(exc).__name__}"
        assert "secret-path" not in r.output
        assert not [e for e in events if e["event"] == "database_unavailable"]


def test_a_broken_pipe_is_quiet_and_not_a_database_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _use_engine(monkeypatch, _Engine(error=BrokenPipeError(errno.EPIPE, "Broken pipe")))
    with capture_logs() as events:
        r = runner.invoke(cli.app, ["ingest", "jobs"])
    assert r.exit_code == cli.EXIT_BROKEN_PIPE == 141
    assert r.stderr == "" and "database" not in r.output
    assert events == []


@pytest.mark.parametrize("daemon", ["worker", "scheduler"])
def test_a_daemon_broken_pipe_is_its_crash_event_not_the_quiet_exit(daemon: str) -> None:
    with capture_logs() as events:
        exit_ = cli._db_failure(BrokenPipeError(errno.EPIPE, "Broken pipe"), daemon)
    assert exit_.exit_code == 1
    assert [e["event"] for e in events] == [f"{daemon}_crashed"]


def test_a_closed_pipe_exits_141_for_the_commands_that_echo_outside_the_engine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ingest list, and the job line of start / parity, are printed outside ``_with_engine``."""
    from types import SimpleNamespace

    def pipe(*a: Any, **k: Any) -> None:
        raise BrokenPipeError(errno.EPIPE, "Broken pipe")

    monkeypatch.setattr(cli.typer, "echo", pipe)
    r = runner.invoke(cli.app, ["ingest", "list", "--json"])
    assert r.exit_code == 141 and r.stderr == ""
    started = SimpleNamespace(job_id=1, status="queued", created=True, coalesced=False,
                              merged_fields=[])  # fmt: skip
    monkeypatch.setattr(cli, "_setup", lambda: None)
    monkeypatch.setattr(cli, "_with_engine", lambda settings, fn, **kw: started)
    monkeypatch.setattr(cli, "_actor", lambda person: "cli/x")
    for argv in (["ingest", "start", "s", "e"], ["ingest", "parity", "s", "e"]):
        r = runner.invoke(cli.app, argv)
        assert r.exit_code == 141, (argv, r.output)


def test_a_really_closed_pipe_ends_the_process_with_141() -> None:
    """The real thing: the reader closes before the process writes (no CliRunner)."""
    import os
    import subprocess
    import sys

    env = {**os.environ, "CEM_ENVIRONMENT": "dev"}
    p = subprocess.Popen(
        [sys.executable, "-c", "from cem.cli import app; app()", "ingest", "list", "--json"],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env,
    )  # fmt: skip
    assert p.stdout is not None
    p.stdout.close()  # the reader went away before the first byte
    err = p.stderr.read() if p.stderr else b""
    assert p.wait(timeout=60) == 141, err
    assert err == b""


def _run_cem(
    argv: list[str], *, env: dict[str, str], close_stdout: bool, close_stderr: bool
) -> tuple[int, bytes]:
    """Run ``cem`` for real with the reader of stdout and/or stderr already gone.

    Returns (exit code, the stderr bytes read when stderr stayed open)."""
    import os
    import subprocess
    import sys

    full_env = {**os.environ, **env}
    out_r, out_w = os.pipe()
    err_r, err_w = os.pipe()
    if close_stdout:
        os.close(out_r)
    if close_stderr:
        os.close(err_r)
    p = subprocess.Popen(  # noqa: S603  (fixed interpreter, test-owned argv)
        [sys.executable, "-c", "from cem.cli import app; app()", *argv],
        stdout=out_w, stderr=err_w, env=full_env,
    )  # fmt: skip
    os.close(out_w)
    os.close(err_w)
    try:
        err = b"" if close_stderr else os.read(err_r, 65536)
        return p.wait(timeout=60), err
    finally:
        if not close_stdout:
            os.close(out_r)
        if not close_stderr:
            os.close(err_r)


_REFUSED = {"CEM_ENVIRONMENT": "dev", "CEM_DATABASE_URL": "postgresql+psycopg://u:p@127.0.0.1:1/db"}


@pytest.mark.parametrize("argv", [["ingest", "jobs"], ["ingest", "worker", "--once"]])
def test_a_closed_stderr_does_not_replace_the_database_unavailable_exit_3(argv: list[str]) -> None:
    code, _ = _run_cem(argv, env=_REFUSED, close_stdout=False, close_stderr=True)
    assert code == 3


def test_a_closed_stderr_does_not_replace_the_configuration_exit_2() -> None:
    code, _ = _run_cem(
        ["ingest", "jobs"], env={"CEM_ENVIRONMENT": ""}, close_stdout=False, close_stderr=True
    )
    assert code == 2


def test_an_open_stderr_still_carries_the_error_line() -> None:
    code, err = _run_cem(["ingest", "jobs"], env=_REFUSED, close_stdout=False, close_stderr=False)
    assert code == 3 and b"database_unavailable" in err


@pytest.mark.parametrize("close_stderr", [False, True])
def test_a_closed_stdout_is_141_whether_or_not_stderr_is_closed(close_stderr: bool) -> None:
    code, err = _run_cem(
        ["ingest", "list", "--json"],
        env={"CEM_ENVIRONMENT": "dev"},
        close_stdout=True,
        close_stderr=close_stderr,
    )
    assert code == 141 and err == b""


def test_db_upgrade_broken_pipe_and_other_oserror(monkeypatch: pytest.MonkeyPatch) -> None:
    for exc, code in ((BrokenPipeError(), 141), (OSError(errno.ENOSPC, "full"), 1),
                      (ConnectionRefusedError(), 3)):  # fmt: skip

        def boom(cfg: Any, rev: str, exc: OSError = exc) -> None:
            raise exc

        monkeypatch.setattr("alembic.command.upgrade", boom)
        r = runner.invoke(cli.app, ["db", "upgrade"])
        assert r.exit_code == code, r.output


def test_bad_configuration_is_exit_2_without_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CEM_INGEST_LEASE_S", "banana-value")
    r = runner.invoke(cli.app, ["ingest", "status"])
    assert r.exit_code == 2
    assert "CEM_INGEST_LEASE_S" in r.stderr and "banana-value" not in r.output


def test_unknown_choice_is_exit_2() -> None:
    assert runner.invoke(cli.app, ["ingest", "jobs", "--status", "bogus"]).exit_code == 2
    assert runner.invoke(cli.app, ["ingest", "jobs", "--kind", "bogus"]).exit_code == 2
    assert runner.invoke(cli.app, ["ingest", "start", "sf", "a", "--kind", "parity"]).exit_code == 2


def test_status_json(monkeypatch: pytest.MonkeyPatch) -> None:
    row = {"queued": 1, "queued_due": 1, "running": 0, "paused": 0, "expired_leases": 0,
           "oldest_due_age": None}  # fmt: skip
    _use_engine(monkeypatch, _Engine(FakeConn(rows=[row])))
    r = runner.invoke(cli.app, ["ingest", "status", "--json"])
    assert r.exit_code == 0 and json.loads(r.stdout)["queued"] == 1


def test_jobs_json_filters_and_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConn(rows=[JOB, {**JOB, "job_id": 2}])
    _use_engine(monkeypatch, _Engine(conn))
    r = runner.invoke(
        cli.app,
        ["ingest", "jobs", "--json", "--limit", "1", "--kind", "manual", "--status", "queued",
         "--source-system", "sf", "--entity", "account"],
    )  # fmt: skip
    assert r.exit_code == 0, r.output
    page = json.loads(r.stdout)
    assert [j["job_id"] for j in page["items"]] == [3] and page["next_cursor"]
    sql, params = conn.calls[1]
    assert "j.kind = :kind" in sql and "s.code = :source_system" in sql
    assert params["kind"] == "manual" and params["entity"] == "account"
    # a bad cursor is a bad-input exit, not a traceback
    r = runner.invoke(cli.app, ["ingest", "jobs", "--cursor", "garbage"])
    assert r.exit_code == 2 and "invalid_cursor" in r.stderr
    # the cursor round-trips; in text mode the next cursor is the LAST stdout line (a result, not a log)
    r = runner.invoke(cli.app, ["ingest", "jobs", "--limit", "1", "--cursor", page["next_cursor"]])
    assert r.exit_code == 0 and "next_cursor" not in r.stderr
    assert r.stdout.strip().splitlines()[-1].startswith("next_cursor=")


PARITY = {
    "parity_id": 9, "job_id": 3, "status": "completed", "compare_mode": "payload_hash",
    "key_map": None, "left_source_system": "sf", "left_entity": "account",
    "left_shadow_job_id": None, "right_source_system": "sf", "right_entity": "account",
    "right_shadow_job_id": 2, "matched": 1, "missing_left": 0, "missing_right": 0,
    "differing": 0, "error": None, "started_at": T0, "finished_at": T0,
}  # fmt: skip


def test_parity_show_by_id_or_job(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConn(rows=[PARITY])
    _use_engine(monkeypatch, _Engine(conn))
    r = runner.invoke(cli.app, ["ingest", "parity-show", "9", "--json"])
    assert r.exit_code == 0 and json.loads(r.stdout)["parity_id"] == 9
    assert "WHERE p.parity_id" in conn.calls[1][0]
    r = runner.invoke(cli.app, ["ingest", "parity-show", "--job", "3"])
    assert r.exit_code == 0 and "parity_id=9" in r.stdout
    assert "WHERE p.job_id" in conn.calls[-1][0]


def test_parity_show_needs_exactly_one_selector() -> None:
    assert runner.invoke(cli.app, ["ingest", "parity-show"]).exit_code == 2
    assert runner.invoke(cli.app, ["ingest", "parity-show", "9", "--job", "3"]).exit_code == 2


def test_parity_show_unknown_is_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "parity-show", "9"])
    assert r.exit_code == 2 and "parity_not_found" in r.stderr


def test_parity_diffs_json_with_cursor(monkeypatch: pytest.MonkeyPatch) -> None:
    diff = {"parity_diff_id": 1, "diff_kind": "hash_differs", "left_key": "k", "right_key": "k",
            "left_hash": b"\x01", "right_hash": b"\x02"}  # fmt: skip
    conn = FakeConn(
        script={"WHERE p.parity_id": [PARITY], "FROM landing.parity_diff": [diff, diff]}
    )
    _use_engine(monkeypatch, _Engine(conn))
    r = runner.invoke(cli.app, ["ingest", "parity-diffs", "9", "--limit", "1", "--json"])
    assert r.exit_code == 0, r.output
    out = json.loads(r.stdout)
    assert out["items"][0]["left_hash"] == "01" and out["next_cursor"]
    assert runner.invoke(cli.app, ["ingest", "parity-diffs", "9", "--cursor", "x"]).exit_code == 2


def test_list_json() -> None:
    r = runner.invoke(cli.app, ["ingest", "list", "--json"])
    assert r.exit_code == 0 and isinstance(json.loads(r.stdout), list)


def test_cancel_asks_unless_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    called: list[Any] = []

    async def fake_control(engine: Any, actor: str, job_id: int, action: str) -> Any:
        called.append((actor, job_id, action))
        return type("J", (), {"job_id": job_id, "status": "cancelled", "control_request": None})()

    monkeypatch.setattr("cem.ingestion.service.control_job", fake_control)
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "cancel", "3", "--actor", "alice"], input="n\n")
    assert r.exit_code == 1 and called == []
    r = runner.invoke(cli.app, ["ingest", "cancel", "3", "--actor", "alice"], input="y\n")
    assert r.exit_code == 0 and called == [("cli/alice", 3, "cancel")]
    called.clear()
    r = runner.invoke(cli.app, ["ingest", "cancel", "3", "--yes"])
    assert r.exit_code == 0 and called and called[0][0].startswith("cli/")


def test_feed_pause_confirms_only_without_until(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Any] = []

    async def fake_pause(engine: Any, actor: str, ss: str, entity: str, until: Any) -> None:
        calls.append((actor, ss, entity, until))

    monkeypatch.setattr("cem.ingestion.service.pause_feed", fake_pause)
    _use_engine(monkeypatch, _Engine())
    assert runner.invoke(cli.app, ["ingest", "feed-pause", "sf", "a"], input="n\n").exit_code == 1
    assert calls == []
    assert runner.invoke(cli.app, ["ingest", "feed-pause", "sf", "a", "-y"]).exit_code == 0
    until = ["--until", "2026-12-01T00:00:00+00:00"]
    r = runner.invoke(cli.app, ["ingest", "feed-pause", "sf", "a", *until])  # no prompt needed
    assert r.exit_code == 0 and len(calls) == 2


def test_actor_help_shows_the_real_default() -> None:
    r = runner.invoke(cli.app, ["ingest", "pause", "--help"])
    # Rich emits ANSI codes under CI (GITHUB_ACTIONS) and wraps/boxes long defaults:
    # strip escapes and panel borders, then join whitespace and de-wrap.
    plain = re.sub(r"\x1b\[[0-9;]*[A-Za-z]", "", r.stdout).replace("│", " ")
    flat = "".join(plain.split())
    assert cli._USER in flat and "cli/<person>" in flat


def test_actor_is_prefixed_once() -> None:
    assert cli._actor("alice") == "cli/alice"
    assert cli._actor("cli/alice") == "cli/alice"
    assert cli._actor(None) == f"cli/{cli._USER}"


def test_db_upgrade_uses_the_package_alembic_ini_not_the_cwd(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    (tmp_path / "alembic.ini").write_text("[alembic]\nscript_location = /nonexistent\n")
    monkeypatch.chdir(tmp_path)
    seen: list[str] = []
    monkeypatch.setattr(
        "alembic.command.upgrade", lambda cfg, rev: seen.append(cfg.config_file_name or "")
    )
    r = runner.invoke(cli.app, ["db", "upgrade"])
    assert r.exit_code == 0, r.output
    assert seen and not seen[0].startswith(str(tmp_path))
    assert seen[0].endswith("alembic.ini") and cli._alembic_ini().name == "alembic.ini"


def test_db_upgrade_database_down_is_exit_3(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(cfg: Any, rev: str) -> None:
        raise OperationalError("x", {}, Exception("secret-host"))

    monkeypatch.setattr("alembic.command.upgrade", boom)
    r = runner.invoke(cli.app, ["db", "upgrade"])
    assert r.exit_code == 3 and "secret-host" not in r.output


def test_non_availability_db_error_is_exit_1_database_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for exc in (
        ProgrammingError("SELECT secret", {"p": "SECRET-PARAM"}, Exception("undefined table")),
        IntegrityError("INSERT secret", {"p": "SECRET-PARAM"}, Exception("duplicate")),
    ):
        _use_engine(monkeypatch, _Engine(error=exc))
        r = runner.invoke(cli.app, ["ingest", "status"])
        assert r.exit_code == 1
        assert r.stderr.strip() == f"error: database_error: {type(exc).__name__}"
        assert "SECRET" not in r.output


def test_db_upgrade_failing_migration_is_exit_1_not_3(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(cfg: Any, rev: str) -> None:
        raise ProgrammingError("x", {}, Exception("secret-host"))

    monkeypatch.setattr("alembic.command.upgrade", boom)
    r = runner.invoke(cli.app, ["db", "upgrade"])
    assert r.exit_code == 1 and "database_error: ProgrammingError" in r.stderr
    assert "secret-host" not in r.output


def test_db_upgrade_raw_psycopg_errors_are_classified_without_their_text(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """U4 (round 2): migrations run SQL on the raw driver cursor, so psycopg's own errors escape
    alembic unwrapped. A lock timeout is 'unavailable' (exit 3); a failing guard is a database
    error (exit 1); neither prints the server's message (DETAIL / CONTEXT)."""
    import psycopg

    cases = [
        (psycopg.errors.LockNotAvailable("canceling statement due to lock timeout secret-detail"), 3,
         "error: database_unavailable: LockNotAvailable"),
        (psycopg.errors.RaiseException("guard says secret-detail\nDETAIL: secret-detail"), 1,
         "error: database_error: RaiseException"),
    ]  # fmt: skip
    for exc, code, line in cases:

        def boom(cfg: Any, rev: str, exc: Exception = exc) -> None:
            raise exc

        monkeypatch.setattr("alembic.command.upgrade", boom)
        r = runner.invoke(cli.app, ["db", "upgrade"])
        assert r.exit_code == code and line in r.stderr
        assert "secret-detail" not in r.output


def test_db_upgrade_alembic_command_error_is_a_clean_exit_2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from alembic.util import CommandError

    def boom(cfg: Any, rev: str) -> None:
        raise CommandError("Can't locate revision identified by 'nope'")

    monkeypatch.setattr("alembic.command.upgrade", boom)
    r = runner.invoke(cli.app, ["db", "upgrade", "nope"])
    assert r.exit_code == 2 and "migration_error" in r.stderr
    assert "Traceback" not in r.output


def test_worker_pool_too_small_is_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "worker", "--concurrency", "9", "--once"])
    assert r.exit_code == 2 and "pool_too_small" in r.stderr


def test_ingest_run_of_a_full_compare_loader_exits_2_and_names_the_way(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.base import Loader

    class Fc(Loader):
        source_system = "sf"
        entity = "account"
        load_kind = "full_compare"

        async def fetch_page(self, ctx: Any) -> Any:
            raise AssertionError("must not run")

    monkeypatch.setattr("cem.ingestion.registry.get_loader", lambda s, e: Fc)
    _use_engine(monkeypatch, _Engine())
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert result.exit_code == 2
    assert "cem ingest start" in result.output


def _manual_loader(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.ingestion.base import Loader

    class Delta(Loader):
        source_system = "sf"
        entity = "account"
        load_kind = "delta"

        async def fetch_page(self, ctx: Any) -> Any:
            raise AssertionError("the command must not read the source itself")

    monkeypatch.setattr("cem.ingestion.registry.get_loader", lambda s, e: Delta)
    _use_engine(monkeypatch, _Engine())


def test_ingest_run_runs_the_loader_as_a_manual_job_of_the_actor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.runner import RunResult

    _manual_loader(monkeypatch)
    seen: dict[str, Any] = {}

    async def fake(
        engine: Any, actor: str, loader: Any, session: Any, *, batch_size: int, **kw: Any
    ) -> Any:
        seen.update(actor=actor, entity=loader.entity, batch_size=batch_size)
        return RunResult(7, "succeeded", 3, 2, 1, "wm", None, False)

    monkeypatch.setattr("cem.ingestion.service.run_manual_job", fake)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account", "--actor", "jane"])
    assert result.exit_code == 0
    assert "batch=7 status=succeeded received=3 changed=2 rejected=1" in result.output
    assert seen["actor"] == "cli/jane" and seen["entity"] == "account"


def test_ingest_run_of_a_failed_run_exits_1_with_the_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.runner import RunResult

    _manual_loader(monkeypatch)

    async def fake(*args: Any, **kw: Any) -> Any:
        return RunResult(7, "failed", 0, 0, 0, None, "OSError", True)

    monkeypatch.setattr("cem.ingestion.service.run_manual_job", fake)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert (
        result.exit_code == 1
        and "status=failed" in result.output
        and "error=OSError" in result.output
    )


def test_ingest_run_is_refused_while_a_job_holds_the_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion.errors import ConflictingActiveJobError

    _manual_loader(monkeypatch)

    async def fake(*args: Any, **kw: Any) -> Any:
        raise ConflictingActiveJobError("job 17 (running) already holds this feed's lane", 17)

    monkeypatch.setattr("cem.ingestion.service.run_manual_job", fake)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert result.exit_code == 2
    assert "conflicting_active_job" in result.stderr and "job 17" in result.stderr
    assert "batch=" not in result.output  # nothing ran


def _sigterm_run(
    monkeypatch: pytest.MonkeyPatch,
    *,
    job_id: int | None,
    outcome: str,
    second_sigterm: bool = False,
) -> list[str]:
    """``ingest run`` whose run gets one SIGTERM. The fake's release (its CancelledError handler)
    takes several loop turns; ``outcome`` is what it records: ``released``, ``not_ours`` or
    ``raises`` (the release fails). ``second_sigterm`` sends another signal from inside the release,
    after the first cancellation was delivered."""
    import os
    import signal

    _manual_loader(monkeypatch)
    events: list[str] = []

    async def fake(*args: Any, progress: Any, **kw: Any) -> Any:
        progress.job_id = job_id
        os.kill(os.getpid(), signal.SIGTERM)
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            if second_sigterm:
                os.kill(os.getpid(), signal.SIGTERM)
            for _ in range(3):  # the release: a repeated SIGTERM must not cut it short
                await asyncio.sleep(0.01)
            if outcome == "raises":
                raise OSError("database went away") from None
            progress.released, progress.not_ours = outcome == "released", outcome == "not_ours"
            events.append("release done")
            raise

    monkeypatch.setattr("cem.ingestion.service.run_manual_job", fake)
    return events


@pytest.mark.parametrize(
    ("job_id", "outcome", "text"),
    [
        (9, "released", "job 9 was returned to the queue"),
        (9, "not_ours", "job 9 is no longer held by this run (a worker has it)"),
        (9, "raises", "job 9 was left to its lease"),
        (None, "released", "before the job was started"),
    ],
)
def test_ingest_run_on_sigterm_cancels_the_run_and_exits_143(
    monkeypatch: pytest.MonkeyPatch, job_id: int | None, outcome: str, text: str
) -> None:
    events = _sigterm_run(monkeypatch, job_id=job_id, outcome=outcome)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert events == ([] if outcome == "raises" else ["release done"])
    assert result.exit_code == 143 and text in result.stderr
    assert "Traceback" not in result.output and "database_unavailable" not in result.output


def test_a_second_sigterm_does_not_interrupt_the_release(monkeypatch: pytest.MonkeyPatch) -> None:
    events = _sigterm_run(monkeypatch, job_id=9, outcome="released", second_sigterm=True)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert events == ["release done"]  # the release ran to the end despite the second signal
    assert result.exit_code == 143 and "job 9 was returned to the queue" in result.stderr


def test_a_failure_without_sigterm_is_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    _manual_loader(monkeypatch)

    async def fake(*args: Any, **kw: Any) -> Any:
        raise OSError("boom")

    monkeypatch.setattr("cem.ingestion.service.run_manual_job", fake)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert result.exit_code != 0 and result.exit_code != 143


def test_sigterm_during_cleanup_after_the_run_reports_the_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import os
    import signal

    from cem.ingestion.runner import RunResult

    _manual_loader(monkeypatch)

    async def fake(*args: Any, **kw: Any) -> Any:
        return RunResult(7, "succeeded", 3, 2, 1, "wm", None, False)

    async def slow_close(self: Any) -> None:
        os.kill(os.getpid(), signal.SIGTERM)  # lands after the run finished
        await asyncio.sleep(0.05)

    monkeypatch.setattr("cem.ingestion.service.run_manual_job", fake)
    monkeypatch.setattr("cem.ingestion.session.SessionPool.aclose", slow_close)
    result = runner.invoke(cli.app, ["ingest", "run", "sf", "account"])
    assert result.exit_code == 0 and "status=succeeded" in result.output
    assert "Traceback" not in result.output


def test_the_refusal_says_how_to_clear_a_stale_job() -> None:
    from cem.ingestion.jobs import _refusal_message

    assert "`cem ingest cancel 5` frees the lane without a worker" in _refusal_message(
        5, "queued", False
    )
    expired = _refusal_message(5, "running", True)
    assert "cem ingest worker --once` reclaims it" in expired and "cem ingest cancel 5" in expired
    assert "worker" not in _refusal_message(5, "running", False)  # a live job: wait for it
    paused = _refusal_message(5, "paused", False)
    assert "resume 5` only queues it" in paused and "cancel 5` frees the lane" in paused


def test_purge_seen_command_reports_the_count(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake(engine: Any, batch: int, actor: str) -> int:
        return 12

    async def fake_pairs(engine: Any, batch: int, actor: str) -> int:
        return 7

    monkeypatch.setattr("cem.ingestion.scheduler.purge_full_compare_seen", fake)
    monkeypatch.setattr("cem.ingestion.scheduler.purge_parity_pairs", fake_pairs)
    _use_engine(monkeypatch, _Engine())
    result = runner.invoke(cli.app, ["ingest", "purge-seen"])
    assert result.exit_code == 0 and "purged 12 full_compare seen keys" in result.output
    assert "purged 7 parity scratch pairs" in result.output


# ---- logging --------------------------------------------------------------------------------


class _Configured:
    """Stands in for ``configure_logging``: records what each command asked for."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, bool, dict[str, Any]]] = []

    def __call__(self, level: str, json: bool, **kw: Any) -> None:
        self.calls.append((level, json, kw))


@pytest.fixture
def configured(monkeypatch: pytest.MonkeyPatch) -> _Configured:
    spy = _Configured()
    monkeypatch.setattr(cli, "configure_logging", spy)
    return spy


def _noop_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run(self: Any, *a: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr("cem.ingestion.worker.Worker.run", run)
    status_row = {"queued": 0, "queued_due": 0, "running": 0, "paused": 0, "expired_leases": 0,
                  "oldest_due_age": None}  # fmt: skip
    _use_engine(monkeypatch, _Engine(FakeConn(rows=[status_row])))  # ``ingest status`` works too


def test_each_command_logs_under_its_own_service_name(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    _noop_worker(monkeypatch)

    async def run_scheduler(*a: Any, **kw: Any) -> None:
        return None

    monkeypatch.setattr("cem.ingestion.scheduler.run_scheduler", run_scheduler)
    for argv in (
        ["ingest", "worker", "--once"],
        ["ingest", "scheduler", "--once"],
        ["ingest", "status"],
    ):
        assert runner.invoke(cli.app, argv).exit_code == 0, argv
    services = [kw["service"] for _, _, kw in configured.calls]
    assert services == ["cem-worker", "cem-scheduler", "cem-cli"]
    for _, _, kw in configured.calls:
        assert kw["version"] and kw["environment"] == "dev" and kw["instance"]
    assert configured.calls[0][2]["instance"].count(":") == 2  # the worker id


def test_json_logs_default_per_kind_of_command_and_follow_the_flag(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    _noop_worker(monkeypatch)
    runner.invoke(cli.app, ["ingest", "worker", "--once"])
    runner.invoke(cli.app, ["ingest", "status"])  # interactive: human text unless asked
    runner.invoke(cli.app, ["--log-json", "ingest", "status"])
    runner.invoke(cli.app, ["--no-log-json", "ingest", "worker", "--once"])
    assert [j for _, j, _ in configured.calls] == [True, False, True, False]
    monkeypatch.setenv("CEM_LOG_JSON", "true")  # set on purpose: honoured by every command
    get_settings.cache_clear()
    runner.invoke(cli.app, ["ingest", "status"])
    assert configured.calls[-1][1] is True


def test_verbosity_flags_change_the_level(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    _noop_worker(monkeypatch)
    for argv in (["-v"], ["-q"], ["-qq"], []):
        runner.invoke(cli.app, [*argv, "ingest", "status"])
    assert [lvl for lvl, _, _ in configured.calls] == ["DEBUG", "WARNING", "ERROR", "CRITICAL"]


def test_a_worker_crash_is_a_structured_fatal_event_and_exit_1(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    async def run(self: Any, *a: Any, **kw: Any) -> None:
        raise RuntimeError("boom with SECRET-TOKEN")

    monkeypatch.setattr("cem.ingestion.worker.Worker.run", run)
    _use_engine(monkeypatch, _Engine())
    with capture_logs() as events:
        r = runner.invoke(cli.app, ["ingest", "worker"])
    assert r.exit_code == 1
    (crash,) = [e for e in events if e["event"] == "worker_crashed"]
    assert crash["log_level"] == "critical" and crash["error_type"] == "RuntimeError"
    assert crash["error_code"] == "worker_crashed" and isinstance(crash["exc_info"], RuntimeError)
    assert "SECRET" not in str({k: v for k, v in crash.items() if k != "exc_info"})
    assert "SECRET" not in r.output


def test_a_scheduler_crash_is_a_structured_fatal_event_and_exit_1(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    async def run_scheduler(*a: Any, **kw: Any) -> None:
        raise ValueError("boom")

    monkeypatch.setattr("cem.ingestion.scheduler.run_scheduler", run_scheduler)
    _use_engine(monkeypatch, _Engine())
    with capture_logs() as events:
        r = runner.invoke(cli.app, ["ingest", "scheduler"])
    assert r.exit_code == 1
    (crash,) = [e for e in events if e["event"] == "scheduler_crashed"]
    assert (crash["log_level"], crash["error_type"]) == ("critical", "ValueError")


def test_database_unavailable_keeps_exit_3_and_logs_it(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    async def run(self: Any, *a: Any, **kw: Any) -> None:
        raise OperationalError("SELECT secret", {"p": "SECRET-PARAM"}, Exception("refused"))

    monkeypatch.setattr("cem.ingestion.worker.Worker.run", run)
    _use_engine(monkeypatch, _Engine())
    with capture_logs() as events:
        r = runner.invoke(cli.app, ["ingest", "worker"])
    assert r.exit_code == 3 and "database_unavailable: OperationalError" in r.stderr
    (crash,) = [e for e in events if e["event"] == "worker_crashed"]
    assert (crash["log_level"], crash["error_code"]) == ("critical", "database_unavailable")

    _use_engine(monkeypatch, _Engine(error=ConnectionRefusedError("refused to 10.0.0.1")))
    with capture_logs() as events:
        assert runner.invoke(cli.app, ["ingest", "status"]).exit_code == 3
    (err,) = [e for e in events if e["event"] == "database_unavailable"]
    assert err["log_level"] == "error" and "10.0.0.1" not in str(
        {k: v for k, v in err.items() if k != "exc_info"}
    )


def test_purge_commands_record_the_person_not_the_scheduler(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    actors: list[str] = []

    async def purge_shadow(engine: Any, days: int, actor: str = "scheduler") -> int:
        actors.append(actor)
        return 0

    async def purge_seen(engine: Any, batch: int, actor: str = "scheduler") -> int:
        actors.append(actor)
        return 0

    monkeypatch.setattr("cem.ingestion.scheduler.purge_shadow", purge_shadow)
    pair_actors: list[str] = []

    async def purge_pairs(engine: Any, batch: int, actor: str = "scheduler") -> int:
        pair_actors.append(actor)
        return 0

    monkeypatch.setattr("cem.ingestion.scheduler.purge_full_compare_seen", purge_seen)
    monkeypatch.setattr("cem.ingestion.scheduler.purge_parity_pairs", purge_pairs)
    _use_engine(monkeypatch, _Engine())
    for argv in (["purge-shadow", "--actor", "jane"], ["purge-seen", "--actor", "cli/jane"],
                 ["purge-shadow"], ["purge-seen"]):  # fmt: skip
        assert runner.invoke(cli.app, ["ingest", *argv]).exit_code == 0, argv
    assert actors == ["cli/jane", "cli/jane", f"cli/{cli._USER}", f"cli/{cli._USER}"]
    assert pair_actors == ["cli/jane", f"cli/{cli._USER}"]  # purge-seen also sweeps parity pairs


def _control_rows(n: int) -> list[dict[str, Any]]:
    return [
        {
            "control_id": i, "action": "cancel", "outcome": "requested", "actor": "cli/alice",
            "error_code": None, "request_id": None, "at": T0,
        }
        for i in range(1, n + 1)
    ]  # fmt: skip


def test_controls_prints_and_json(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = FakeConn(
        script={"FROM landing.ingest_job j": [JOB], "ingest_job_control": _control_rows(1)}
    )
    _use_engine(monkeypatch, _Engine(conn))
    r = runner.invoke(cli.app, ["ingest", "controls", "3", "--json"])
    assert r.exit_code == 0, r.output
    body = json.loads(r.stdout)  # the API shape
    assert set(body) == {"job_id", "items", "next_cursor"}
    assert body["job_id"] == 3 and body["next_cursor"] is None
    assert body["items"][0]["outcome"] == "requested"
    r = runner.invoke(cli.app, ["ingest", "controls", "3"])
    assert r.exit_code == 0 and "cancel\trequested\tcli/alice" in r.stdout

    _use_engine(monkeypatch, _Engine(FakeConn()))  # no such job
    r = runner.invoke(cli.app, ["ingest", "controls", "3"])
    assert r.exit_code == 2 and "job_not_found" in r.stderr


def test_controls_is_keyset_paged_on_control_id(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.schemas.pagination import decode_control_cursor

    conn = FakeConn(
        script={"FROM landing.ingest_job j": [JOB], "ingest_job_control": _control_rows(3)}
    )
    _use_engine(monkeypatch, _Engine(conn))
    r = runner.invoke(cli.app, ["ingest", "controls", "3", "--limit", "2", "--json"])
    assert r.exit_code == 0, r.output
    body = json.loads(r.stdout)
    assert [c["control_id"] for c in body["items"]] == [1, 2]
    assert decode_control_cursor(body["next_cursor"]) == 2
    sql, params = conn.calls[-1]
    assert "ORDER BY control_id" in sql and params["limit"] == 3
    r = runner.invoke(cli.app, ["ingest", "controls", "3", "--limit", "2"])
    assert r.stdout.splitlines()[-1].startswith("next_cursor=")
    r = runner.invoke(
        cli.app, ["ingest", "controls", "3", "--cursor", body["next_cursor"], "--json"]
    )
    sql, params = conn.calls[-1]
    assert "control_id > :after_id" in sql and params["after_id"] == 2
    assert runner.invoke(cli.app, ["ingest", "controls", "3", "--limit", "501"]).exit_code == 2
    assert runner.invoke(cli.app, ["ingest", "controls", "3", "--cursor", "!"]).exit_code == 2


# ---- Q3 / Q4: --actor follows the API's rules, and is refused rather than clipped ---------------


@pytest.mark.parametrize(
    "bad", ["   ", "a\x07b", "a\u202eb", "x" * 197, "cli/" + "x" * 197]
)  # cap: 200 - len("cli") - 1 = 196
def test_a_bad_actor_is_exit_2_for_every_command_that_takes_one(
    monkeypatch: pytest.MonkeyPatch, bad: str
) -> None:
    called: list[Any] = []

    async def fake_control(engine: Any, actor: str, job_id: int, action: str) -> Any:
        called.append(actor)

    monkeypatch.setattr("cem.ingestion.service.control_job", fake_control)
    _use_engine(monkeypatch, _Engine())
    for argv in (
        ["pause", "3"],
        ["cancel", "3", "--yes"],
        ["purge-seen"],
        ["feed-resume", "a", "b"],
    ):
        r = runner.invoke(cli.app, ["ingest", *argv, "--actor", bad])
        assert r.exit_code == 2, (argv, r.output)
        assert "invalid_actor" in r.stderr and "xxxx" not in r.output
    assert called == []


def test_the_longest_allowed_actor_passes_unclipped(monkeypatch: pytest.MonkeyPatch) -> None:
    called: list[str] = []

    async def fake_control(engine: Any, actor: str, job_id: int, action: str) -> Any:
        called.append(actor)
        return type("J", (), {"job_id": job_id, "status": "paused", "control_request": None})()

    monkeypatch.setattr("cem.ingestion.service.control_job", fake_control)
    _use_engine(monkeypatch, _Engine())
    person = "p" * 196
    assert runner.invoke(cli.app, ["ingest", "pause", "3", "--actor", person]).exit_code == 0
    assert called == ["cli/" + person] and len(called[0]) == 200


# ---- Q6: a busy job is exit 4 (transient) ---------------------------------------------------------


def test_a_busy_job_is_exit_4(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.ingestion.errors import JobBusyError

    async def busy(engine: Any, actor: str, job_id: int, action: str) -> Any:
        raise JobBusyError("job is busy; retry")

    monkeypatch.setattr("cem.ingestion.service.control_job", busy)
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "pause", "3"])
    assert r.exit_code == 4 == cli.EXIT_TRANSIENT
    assert "job_busy" in r.stderr


# ---- Q12: CEM_ENVIRONMENT is required ------------------------------------------------------------


def test_a_missing_environment_is_exit_2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CEM_ENVIRONMENT")
    get_settings.cache_clear()
    r = runner.invoke(cli.app, ["ingest", "status"])
    assert r.exit_code == 2 and "CEM_ENVIRONMENT" in r.stderr


# ---- the person rules (shared with the API) -------------------------------------------------------

_REFUSED_PEOPLE = [
    "ab",  # Co: private use
    "a͸b",  # Cn: unassigned
    "aᅟb",  # Hangul choseong filler
    "aᅠb",  # Hangul jungseong filler
    "ㅤ",  # Hangul filler (alone: looks blank)
    "aﾠb",  # halfwidth Hangul filler
    "a⠀b",  # Braille blank
    "é",  # not NFC: 'e' + combining acute (the NFC form is U+00E9)
]


@pytest.mark.parametrize("bad", _REFUSED_PEOPLE)
def test_the_cli_refuses_invisible_and_non_nfc_people(bad: str) -> None:
    with pytest.raises(typer.Exit) as info:
        cli._actor(bad)
    assert info.value.exit_code == 2


def test_an_nfc_person_is_accepted_and_never_normalised() -> None:
    assert cli._actor("élise") == "cli/élise"


def test_whitespace_after_the_cli_prefix_is_stripped() -> None:
    assert cli._actor("cli/  alice ") == "cli/alice"
    assert cli._actor("  cli/ alice") == "cli/alice"


def test_read_only_commands_never_resolve_or_validate_the_actor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """jobs, status, controls, parity-show, parity-diffs and list name no person: an OS user name
    that is not a valid actor must not stop them, and none of them calls ``_actor``."""

    def boom(person: str | None) -> str:
        raise AssertionError("a read-only command resolved the actor")

    monkeypatch.setattr(cli, "_actor", boom)
    monkeypatch.setattr(cli, "_USER", "bad‮user")
    _use_engine(monkeypatch, _Engine())
    for argv in (
        ["jobs"],
        ["status"],
        ["controls", "3"],
        ["parity-show", "9"],
        ["parity-diffs", "9"],
        ["list"],
    ):
        r = runner.invoke(cli.app, ["ingest", *argv])
        assert "invalid_actor" not in r.output and "resolved the actor" not in str(r.exception), (
            argv,
            r.output,
            r.exception,
        )


def test_a_writing_command_does_validate_a_bad_os_user(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli, "_USER", "bad‮user")
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "pause", "3"])
    assert r.exit_code == 2 and "invalid_actor" in r.stderr


# ---- a malformed database URL never reaches the output or the logs (G5) ------------------------

_CANARY = "CANARYpw9Zq"
_BAD_URL = f"postgresql+psycopg://cem:p@ss:{_CANARY}@host:5432/cem"


@pytest.mark.parametrize("argv", [["db", "upgrade"], ["ingest", "status"], ["ingest", "worker"]])
def test_a_malformed_database_url_exits_2_without_the_value(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    monkeypatch.setenv("CEM_DATABASE_URL", _BAD_URL)
    get_settings.cache_clear()
    with capture_logs() as events:
        r = runner.invoke(cli.app, argv)
    assert r.exit_code == 2
    assert "CEM_DATABASE_URL" in r.output
    assert _CANARY not in r.output + str(r.exception) + str(events)


def test_an_unexpected_cli_error_prints_the_class_only(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(_settings: Any) -> None:
        raise ValueError(f"invalid literal for int() with base 10: '{_CANARY}@host:5432'")

    monkeypatch.setattr("cem.db.engine.create_engine", boom)
    with capture_logs() as events:
        r = runner.invoke(cli.app, ["ingest", "status"])
    assert r.exit_code == 1
    assert "ValueError" in r.output
    assert _CANARY not in r.output
    assert _CANARY not in str([{k: v for k, v in e.items() if k != "exc_info"} for e in events])


def test_db_upgrade_unexpected_error_prints_the_class_only(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(cfg: Any, rev: str) -> None:
        raise ValueError(f"invalid literal for int() with base 10: '{_CANARY}@host:5432'")

    monkeypatch.setattr("alembic.command.upgrade", boom)
    r = runner.invoke(cli.app, ["db", "upgrade"])
    assert r.exit_code == 1
    assert "unexpected_error: ValueError" in r.output
    assert _CANARY not in r.output


def test_feed_pause_refuses_an_until_beyond_3650_days(monkeypatch: pytest.MonkeyPatch) -> None:
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(
        cli.app,
        ["ingest", "feed-pause", "sf", "a", "--until", "9999-12-31T23:59:59-05:00", "--actor", "x"],
    )
    assert r.exit_code == 2  # EXIT_BAD_INPUT
    assert "at most 3650 days" in r.output


@pytest.mark.parametrize("argv", [["db", "upgrade"], ["ingest", "status"]])
def test_non_dev_without_database_tls_exits_2_before_touching_anything(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    monkeypatch.setenv("CEM_ENVIRONMENT", "prod")
    monkeypatch.setenv("CEM_DATABASE_URL", "postgresql+psycopg://cem:pw@db.example.com/cem")
    get_settings.cache_clear()
    called: list[str] = []
    monkeypatch.setattr("alembic.command.upgrade", lambda cfg, rev: called.append(rev))
    r = runner.invoke(cli.app, argv)
    assert r.exit_code == 2 and "sslmode=verify-full" in r.output
    assert "db.example.com" not in r.output and called == []


# ---- R5-5: a database error names the SQLSTATE and the constraint, never the message -----------


class _Diag:
    def __init__(self, constraint_name: object) -> None:
        self.constraint_name = constraint_name
        self.message_primary = "new row for relation violates check SECRET-ROW-VALUE"
        self.message_detail = "Failing row contains (SECRET-ROW-VALUE)"


class _DriverError(Exception):
    def __init__(self, sqlstate: object, constraint: object) -> None:
        super().__init__("failing row SECRET-ROW-VALUE")
        self.sqlstate = sqlstate
        self.diag = _Diag(constraint)


def test_a_database_error_prints_sqlstate_and_constraint_name(
    monkeypatch: pytest.MonkeyPatch, configured: _Configured
) -> None:
    orig = _DriverError("23514", "load_batch_check")
    _use_engine(monkeypatch, _Engine(error=IntegrityError("INSERT secret", {"p": "S"}, orig)))
    with capture_logs() as events:
        r = runner.invoke(cli.app, ["ingest", "status"])
    assert r.exit_code == 1
    assert r.stderr.strip() == "error: database_error: IntegrityError [23514] load_batch_check"
    assert "SECRET-ROW-VALUE" not in r.output
    (err,) = [e for e in events if e["event"] == "database_error"]
    assert (err["sqlstate"], err["constraint"]) == ("23514", "load_batch_check")
    assert "SECRET-ROW-VALUE" not in str({k: v for k, v in err.items() if k != "exc_info"})


@pytest.mark.parametrize(
    ("orig", "line"),
    [
        (_DriverError("23514", None), "IntegrityError [23514]"),
        (_DriverError(None, "load_batch_check1"), "IntegrityError load_batch_check1"),
        (_DriverError(None, None), "IntegrityError"),
        (_DriverError("not a state", "bad name; DROP"), "IntegrityError"),  # wrong shape: omitted
        (Exception("plain"), "IntegrityError"),
    ],
)
def test_the_sqlstate_and_constraint_suffix_is_omitted_when_absent(
    monkeypatch: pytest.MonkeyPatch, orig: Exception, line: str
) -> None:
    _use_engine(monkeypatch, _Engine(error=IntegrityError("INSERT", {}, orig)))
    r = runner.invoke(cli.app, ["ingest", "status"])
    assert r.stderr.strip() == f"error: database_error: {line}"


def test_db_upgrade_prints_the_failed_constraint_of_a_raw_psycopg_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import psycopg

    class _Check(psycopg.errors.CheckViolation):
        sqlstate = "23514"  # type: ignore[assignment]

        @property
        def diag(self) -> Any:  # type: ignore[override]
            return _Diag("load_batch_check")

    def boom(cfg: Any, rev: str) -> None:
        raise _Check("violates check constraint SECRET-ROW-VALUE")

    monkeypatch.setattr("alembic.command.upgrade", boom)
    r = runner.invoke(cli.app, ["db", "upgrade"])
    assert r.exit_code == 1
    assert "database_error: _Check [23514] load_batch_check" in r.stderr
    assert "SECRET-ROW-VALUE" not in r.output


# ---- R5-6: a database URL the application cannot use exits 2 naming the setting ----------------


@pytest.mark.parametrize(
    "url",
    [
        "postgres://cem:pw@db.example.com/cem",
        "mysql://cem:pw@db.example.com/cem",
        "postgresql+asyncpg://cem:pw@db.example.com/cem",
        "postgresql+psycopg:///cem",  # no host
    ],
)
@pytest.mark.parametrize("argv", [["db", "upgrade"], ["ingest", "status"]])
def test_an_unusable_database_driver_or_host_exits_2_naming_the_setting(
    monkeypatch: pytest.MonkeyPatch, argv: list[str], url: str
) -> None:
    monkeypatch.setenv("CEM_DATABASE_URL", url)
    get_settings.cache_clear()
    r = runner.invoke(cli.app, argv)
    assert r.exit_code == 2
    assert "CEM_DATABASE_URL" in r.output
    assert "pw" not in r.output.replace("CEM_DATABASE_URL", "")


# ---- minors 9, 10, 12, 14: merged fields, argument rules --------------------------------------


def test_start_echoes_the_fields_a_merge_changed(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.ingestion import service

    async def fake_start(engine: Any, actor: str, **kw: Any) -> service.StartResult:
        return service.StartResult(7, "queued", False, True, ("priority", "not_before"))

    monkeypatch.setattr("cem.ingestion.service.start_job", fake_start)
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "start", "sf", "account", "--actor", "x"])
    assert r.exit_code == 0, r.output
    assert r.stdout.strip() == (
        "job=7 status=queued created=False coalesced=True merged=priority,not_before"
    )

    async def plain(engine: Any, actor: str, **kw: Any) -> service.StartResult:
        return service.StartResult(7, "queued", True, False)

    monkeypatch.setattr("cem.ingestion.service.start_job", plain)
    r = runner.invoke(cli.app, ["ingest", "start", "sf", "account", "--actor", "x"])
    assert r.stdout.strip() == "job=7 status=queued created=True coalesced=False"


_BAD_ARGS = [
    pytest.param("a\x00b", id="nul"),
    pytest.param("a\nb", id="newline"),
    pytest.param("bad\udcffbyte", id="invalid-utf8-surrogate"),
]
_CASES = [
    ["ingest", "start", "{}", "account", "--actor", "x"],
    ["ingest", "start", "sf", "{}", "--actor", "x"],
    ["ingest", "start", "sf", "account", "--from-watermark", "{}", "--actor", "x"],
    ["ingest", "parity", "{}", "account", "--right-system", "sf", "--right-entity", "a"],
    ["ingest", "parity", "sf", "account", "--right-system", "{}", "--right-entity", "a"],
    ["ingest", "parity", "sf", "account", "--right-system", "sf", "--right-entity", "{}"],
    ["ingest", "parity", "sf", "account", "--right-system", "sf", "--right-entity", "a",
     "--key-map", "{}"],
    ["ingest", "feed-pause", "{}", "account", "--actor", "x", "--yes"],
    ["ingest", "feed-pause", "sf", "{}", "--actor", "x", "--yes"],
    ["ingest", "feed-resume", "{}", "account", "--actor", "x"],
    ["ingest", "feed-resume", "sf", "{}", "--actor", "x"],
    ["ingest", "jobs", "--source-system", "{}"],
    ["ingest", "jobs", "--entity", "{}"],
    ["ingest", "run", "{}", "account"],
]  # fmt: skip


@pytest.mark.parametrize("bad", _BAD_ARGS)
@pytest.mark.parametrize("template", _CASES)
def test_control_characters_and_invalid_utf8_in_arguments_exit_2(
    monkeypatch: pytest.MonkeyPatch, template: list[str], bad: str
) -> None:
    _use_engine(monkeypatch, _Engine())
    argv = [bad if a == "{}" else a for a in template]
    r = runner.invoke(cli.app, argv)
    assert r.exit_code == 2, (argv, r.output, r.exception)
    assert "control characters" in r.stderr
    assert "bad" not in r.stderr and "\udcff" not in r.stderr


def test_an_overlong_argument_is_refused_before_it_is_scanned_or_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(cli.app, ["ingest", "jobs", "--source-system", "x" * 101])
    assert r.exit_code == 2 and "longer than 100" in r.stderr


def test_an_empty_start_watermark_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """An empty start point reads as 'from the beginning': a silent full reload."""
    _use_engine(monkeypatch, _Engine())
    r = runner.invoke(
        cli.app, ["ingest", "start", "sf", "account", "--from-watermark", "", "--actor", "x"]
    )
    assert r.exit_code == 2 and "start_watermark must not be empty" in r.stderr


# ---- a dead stderr never replaces the intended exit code (CR8) ---------------------------------

_PROBE = """
import asyncio, sys
from cem import cli

@cli.app.command("probe-log")
def probe_log() -> None:
    cli._configure(cli.get_settings_or_exit(), cli.SERVICE_CLI)
    cli.log.error("probe")
    cli.typer.echo("result")

@cli.app.command("probe-crash")
def probe_crash() -> None:
    def boom(coro):
        coro.close()
        raise RuntimeError("secret")
    asyncio.run = boom
    settings = cli.get_settings_or_exit()
    cli._configure(settings, cli.SERVICE_WORKER)
    cli._with_engine(settings, lambda e: None, daemon="worker")

@cli.app.command("probe-confirm")
def probe_confirm() -> None:
    cli.typer.confirm("Go?", abort=True)
    cli.typer.echo("DONE")

@cli.app.command("probe-escape")
def probe_escape() -> None:
    raise RuntimeError("escapes the command")

@cli.app.command("probe-exit")
def probe_exit() -> None:
    raise SystemExit("message")

{prelude}
cli.app()
"""

_PROBE_ENV = {
    "CEM_ENVIRONMENT": "dev",
    "CEM_LOG_LEVEL": "INFO",  # the autouse fixture lowers it to CRITICAL for this process
    "CEM_DATABASE_URL": "postgresql+psycopg://u:p@127.0.0.1:1/db",
}


def _run_probe(
    argv: list[str],
    *,
    stderr_mode: str,
    prelude: str = "",
    stdin: bytes = b"",
    env: dict[str, str] | None = None,
    code_template: str | None = None,
) -> tuple[int, bytes, bytes]:
    """Run the CLI for real; ``stderr_mode``: ``dead-pipe`` (reader closed), ``closed`` (``2>&-``),
    ``readonly`` (fd 2 opened read-only: every write is EBADF) or ``open``. Returns (exit code,
    stdout, stderr when it was readable). A run over 60 s is killed."""
    import os
    import subprocess
    import sys

    code = (code_template or _PROBE).replace("{prelude}", prelude)
    full_env = {**os.environ, **_PROBE_ENV, **(env or {})}
    cmd = [sys.executable, "-c", code, *argv]
    if stderr_mode == "closed":  # `2>&-` through the shell, as an operator would write it
        cmd = ["/bin/sh", "-c", 'exec 2>&-; exec "$@"', "sh", *cmd]
    err_r, err_w = os.pipe()
    if stderr_mode == "dead-pipe":
        os.close(err_r)
    ro = os.open(os.devnull, os.O_RDONLY) if stderr_mode == "readonly" else -1
    target: Any = {
        "open": subprocess.PIPE,
        "closed": subprocess.DEVNULL,
        "readonly": ro,
    }.get(stderr_mode, err_w)
    p = subprocess.Popen(  # noqa: S603
        cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=target, env=full_env
    )
    try:
        try:
            out, err = p.communicate(stdin, timeout=60)
        except subprocess.TimeoutExpired:
            p.kill()
            p.communicate()
            raise
        return p.returncode, out, err or b""
    finally:
        os.close(err_w)
        if ro >= 0:
            os.close(ro)
        if stderr_mode != "dead-pipe":
            os.close(err_r)


_DEAD_STDERR_CASES = [
    pytest.param(["probe-crash"], 1, id="daemon-crash-non-database"),
    pytest.param(["probe-log"], 0, id="log-only-success"),
    pytest.param(["ingest", "start"], 2, id="click-usage-error"),
    pytest.param(["ingest", "parity-show"], 2, id="bad-parameter"),
    pytest.param(["probe-confirm"], 1, id="declined-confirmation"),
    pytest.param(["probe-escape"], 1, id="escaping-exception"),
    pytest.param(["probe-exit"], 1, id="system-exit-with-message"),
]


@pytest.mark.parametrize(("argv", "want"), _DEAD_STDERR_CASES)
def test_a_dead_stderr_pipe_keeps_the_intended_exit_code(argv: list[str], want: int) -> None:
    code, _, _ = _run_probe(argv, stderr_mode="dead-pipe", stdin=b"n\n")
    assert code == want


@pytest.mark.parametrize(("argv", "want"), _DEAD_STDERR_CASES)
def test_a_stderr_that_fails_with_ebadf_keeps_the_intended_exit_code(
    argv: list[str], want: int
) -> None:
    code, _, _ = _run_probe(argv, stderr_mode="readonly", stdin=b"n\n")
    assert code == want


@pytest.mark.parametrize(("argv", "want"), _DEAD_STDERR_CASES)
def test_a_closed_stderr_keeps_the_code_and_stdout_clean(argv: list[str], want: int) -> None:
    code, out, _ = _run_probe(argv, stderr_mode="closed", stdin=b"n\n")
    assert code == want
    assert b"probe" not in out and b"error" not in out and b"Usage" not in out
    assert b"Traceback" not in out and b"message" not in out
    assert out in (b"", b"result\n") or b"Go?" in out  # prompts keep their stdout place


def test_a_confirmation_can_be_answered_with_a_closed_stderr() -> None:
    """``n`` declines without running the command, ``y`` runs it (fd 2 was reserved: the prompt
    and the answer do not depend on it)."""
    code, out, _ = _run_probe(["probe-confirm"], stderr_mode="closed", stdin=b"n\n")
    assert code == 1 and b"DONE" not in out
    code, out, _ = _run_probe(["probe-confirm"], stderr_mode="closed", stdin=b"y\n")
    assert code == 0 and b"DONE" in out


def test_a_bad_configuration_under_a_closed_stderr_exits_2_with_empty_stdout() -> None:
    code, out, _ = _run_probe(["ingest", "jobs"], stderr_mode="closed", env={"CEM_ENVIRONMENT": ""})
    assert code == 2 and out == b""


def test_a_bad_configuration_without_a_stderr_prints_nothing_to_stdout(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """``get_settings_or_exit`` is also called outside the command group: its own None guard."""
    import sys

    from cem.config import get_settings_or_exit

    monkeypatch.setenv("CEM_ENVIRONMENT", "")
    get_settings.cache_clear()
    monkeypatch.setattr(sys, "stderr", None)
    with pytest.raises(SystemExit) as exc:
        get_settings_or_exit()
    assert exc.value.code == 2
    assert capsys.readouterr().out == ""


def test_an_escaping_exception_from_the_loader_registry_exits_1_with_a_dead_stderr() -> None:
    prelude = (
        "import cem.ingestion.registry as r\n"
        "def boom(*a, **k): raise ImportError('no loader')\n"
        "r.load_sources = boom\n"
    )
    code, _, _ = _run_probe(["ingest", "list"], stderr_mode="dead-pipe", prelude=prelude, stdin=b"")
    assert code == 1


def test_a_closed_stream_as_stderr_keeps_the_exit_code() -> None:
    prelude = "import os, sys\nsys.stderr = open(os.devnull, 'w')\nsys.stderr.close()\n"
    for argv, want in ((["probe-log"], 0), (["ingest", "start"], 2), (["probe-escape"], 1)):
        code, _, _ = _run_probe(argv, stderr_mode="open", prelude=prelude)
        assert code == want, argv


def test_serve_under_a_closed_stderr_behaves_as_with_an_open_one() -> None:
    """uvloop aborts when fd 2 is free and a file takes it: reserved, serve reports a busy port as
    it does with an open stderr, and a missing CEM_ENVIRONMENT as the configuration error."""
    import socket

    with socket.socket() as busy:
        busy.bind(("127.0.0.1", 0))
        busy.listen()
        port = str(busy.getsockname()[1])
        argv = ["serve", "--port", port]
        open_code, _, _ = _run_probe(argv, stderr_mode="open")
        closed_code, _, _ = _run_probe(argv, stderr_mode="closed")
    assert closed_code == open_code
    assert closed_code == 3  # the bind failure, as with an open stderr
    unset = {"CEM_ENVIRONMENT": ""}
    open_code, _, _ = _run_probe(["serve"], stderr_mode="open", env=unset)
    closed_code, out, _ = _run_probe(["serve"], stderr_mode="closed", env=unset)
    assert closed_code == open_code == 2 and out == b""


def test_a_non_epipe_stderr_error_keeps_the_exit_code() -> None:
    """EIO on every stderr write, and on a flush until the descriptor is repointed (/dev/full does
    not exist on macOS): the exit code must still be the intended one."""
    prelude = (
        "import errno, io, os, sys\n"
        "class Bad(io.TextIOBase):\n"
        "    fixed = False\n"
        "    def write(self, s): raise OSError(errno.EIO, 'io')\n"
        "    def flush(self):\n"
        "        if not self.fixed: raise OSError(errno.EIO, 'io')\n"
        "    def fileno(self):\n"
        "        self.fixed = True\n"
        "        return os.open(os.devnull, os.O_WRONLY)\n"
        "sys.stderr = Bad()\n"
    )
    for argv, want in ((["probe-crash"], 1), (["probe-log"], 0), (["ingest", "start"], 2)):
        code, _, _ = _run_probe(argv, stderr_mode="open", prelude=prelude)
        assert code == want, argv


def test_an_open_stderr_still_carries_the_usage_error_and_logs() -> None:
    code, _, err = _run_probe(["ingest", "start"], stderr_mode="open")
    assert code == 2 and b"Usage" in err
    code, out, err = _run_probe(["probe-log"], stderr_mode="open")
    assert code == 0 and out == b"result\n", (code, out, err)
    assert b"probe" in err, err


def test_a_stderr_that_recovers_is_written_again() -> None:
    """One failed write (EAGAIN, a full disk) must not silence a daemon's logs for good."""
    import errno
    import os

    from cem.cli import _BestEffortStream

    read_fd, write_fd = os.pipe()

    class Flaky:
        fail = True

        def write(self, text: str) -> int:
            if self.fail:
                raise OSError(errno.EAGAIN, "try again")
            return os.write(write_fd, text.encode())

        def flush(self) -> None:
            if self.fail:
                raise OSError(errno.ENOSPC, "full")

        def fileno(self) -> int:
            return write_fd

    real = Flaky()
    stream = _BestEffortStream(real)
    try:
        assert stream.write("lost") == 4
        stream.flush()
        real.fail = False
        stream.write("kept")
        os.close(write_fd)
        assert os.read(read_fd, 100) == b"kept"
    finally:
        os.close(read_fd)


def test_the_best_effort_stream_never_raises_on_a_stream_failure() -> None:
    import io

    from cem.cli import _BestEffortStream

    class NoneWriter:
        def write(self, text: str) -> None:  # returns None, as some wrappers do
            return None

        def flush(self) -> None:
            return None

    assert _BestEffortStream(NoneWriter()).write("abc") == 3
    closed = io.StringIO()
    closed.close()
    stream = _BestEffortStream(closed)
    assert stream.write("abc") == 3  # ValueError: I/O operation on a closed file
    stream.flush()
    stream.writelines(["a", "b"])
    sink = io.StringIO()
    _BestEffortStream(sink).writelines(["a", "b", "c"])
    assert sink.getvalue() == "abc"


def test_the_best_effort_stream_still_raises_an_encoding_error() -> None:
    import io

    from cem.cli import _BestEffortStream

    ascii_only = io.TextIOWrapper(io.BytesIO(), encoding="ascii", errors="strict")
    with pytest.raises(UnicodeEncodeError):
        _BestEffortStream(ascii_only).write("é")


def _failing_tables(monkeypatch: pytest.MonkeyPatch, errors: dict[str, Exception]) -> None:
    from cem.summary import rollup

    async def fake(engine: Any, settings: Any, spec: Any, today: Any, starts: Any = None) -> Any:
        if spec.name in errors:
            raise errors[spec.name]
        return rollup.TableResult(spec.name, 0, 0, 0, 0)

    monkeypatch.setattr(rollup, "rollup_table", fake)
    _use_engine(monkeypatch, _Engine())


def test_a_rollup_pass_with_the_database_down_is_exit_3(monkeypatch: pytest.MonkeyPatch) -> None:
    down = OperationalError("SELECT secret", {"p": "SECRET-PARAM"}, Exception("refused"))
    _failing_tables(
        monkeypatch,
        {"ticket_daily": down, "alert_daily": ConnectionRefusedError("10.0.0.1")},
    )
    r = runner.invoke(cli.app, ["summary", "rollup"])
    assert r.exit_code == 3
    assert r.stderr.strip() == "error: database_unavailable: OperationalError"
    assert "SECRET" not in r.output and "10.0.0.1" not in r.output


def test_a_rollup_pass_with_any_other_failure_is_exit_1(monkeypatch: pytest.MonkeyPatch) -> None:
    down = OperationalError("SELECT 1", {}, Exception("refused"))
    _failing_tables(monkeypatch, {"ticket_daily": down, "alert_daily": ValueError("SECRET")})
    r = runner.invoke(cli.app, ["summary", "rollup"])
    assert r.exit_code == 1
    assert r.stderr.strip() == "error: unexpected_error: RollupFailedError"
    assert "SECRET" not in r.output


def test_ingest_list_needs_no_configuration(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`cem ingest list` stays config-free: with CEM_ENVIRONMENT unset it lists the built-ins, exit 0."""
    from cem.config import get_settings

    monkeypatch.chdir(tmp_path)  # Settings reads .env from the cwd: none here
    monkeypatch.delenv("CEM_ENVIRONMENT", raising=False)
    monkeypatch.setenv("CEM_INGEST_SOURCE_MODULES", "secret_module_name_x")
    get_settings.cache_clear()
    try:
        r = runner.invoke(cli.app, ["ingest", "list"])
    finally:
        get_settings.cache_clear()
    assert r.exit_code == 0, r.output
    assert "example_http" in r.stdout
    assert "Traceback" not in r.output and "secret_module_name_x" not in r.output
    assert "note: adopter source modules not loaded: invalid configuration" in r.stderr


def test_ingest_list_with_an_unimportable_source_module_exits_2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from cem.ingestion import registry

    def boom(*a: Any, **k: Any) -> None:
        raise registry.SourceModuleError(
            "cannot import source module 'nope_mod' (CEM_INGEST_SOURCE_MODULES)"
        )

    monkeypatch.setattr(registry, "load_sources", boom)
    r = runner.invoke(cli.app, ["ingest", "list"])
    assert r.exit_code == 2, r.output
    assert "error: invalid configuration: cannot import source module 'nope_mod'" in r.stderr
    assert "Traceback" not in r.output


def test_setup_with_an_unimportable_source_module_exits_2(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.ingestion import registry

    def boom(*a: Any, **k: Any) -> None:
        raise registry.SourceModuleError(
            "cannot import source module 'nope_mod' (CEM_INGEST_SOURCE_MODULES)"
        )

    monkeypatch.setattr(cli, "get_settings_or_exit", lambda: object())
    monkeypatch.setattr(cli, "_configure", lambda *a, **k: None)
    monkeypatch.setattr(registry, "load_sources", boom)
    with pytest.raises(typer.Exit) as ei:
        cli._setup()
    assert ei.value.exit_code == 2
