"""``scripts/run``: what each script runs, from any directory, with whatever ``python`` is on PATH.
``scripts/webjobs``: the App Service WebJob archives and how their ``run.sh`` finds the app."""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import signal
import stat
import subprocess
import sys
import time
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
RUN = REPO / "scripts" / "run"
WEBJOBS = REPO / "scripts" / "webjobs"

_FAKE_PYTHON = """#!/bin/sh
printf '%s\\n' "$0" "$PYTHONPATH" "$$" "$@" > "$RECORD"
"""


def _fake_python(directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    fake = directory / "python"
    fake.write_text(_FAKE_PYTHON)
    fake.chmod(0o755)
    return fake


def _run(
    tmp_path: Path, command: list[str], extra_env: dict[str, str]
) -> tuple[str, str, int, list[str], int]:
    """(python used, PYTHONPATH, its pid, its argv, pid of the started script)."""
    _fake_python(tmp_path / "bin")
    record = tmp_path / "record"
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir(exist_ok=True)
    env = {
        "PATH": f"{tmp_path / 'bin'}{os.pathsep}/usr/bin{os.pathsep}/bin",
        "RECORD": str(record),
        **extra_env,
    }
    with subprocess.Popen(command, cwd=elsewhere, env=env) as process:  # noqa: S603
        assert process.wait(timeout=30) == 0
    python, pythonpath, pid, *argv = record.read_text().splitlines()
    return python, pythonpath, int(pid), argv, process.pid


API = ["-m", "cem", "serve", "--host", "0.0.0.0", "--port", "8000"]  # noqa: S104


@pytest.mark.parametrize(
    ("script", "argv"),
    [
        ("api.sh", API),
        ("worker.sh", ["-m", "cem", "ingest", "worker"]),
        ("scheduler.sh", ["-m", "cem", "ingest", "scheduler"]),
    ],
)
def test_script_execs_python_from_the_source_tree(
    tmp_path: Path, script: str, argv: list[str]
) -> None:
    path = RUN / script
    assert path.stat().st_mode & stat.S_IXUSR
    python, pythonpath, pid, got, started = _run(tmp_path, [str(path)], {})
    assert got == argv
    assert pythonpath == f"{REPO}/src"
    assert python == str(tmp_path / "bin" / "python")
    assert pid == started  # exec: python IS the process that gets SIGTERM


def test_port_host_extra_arguments_and_an_existing_pythonpath(tmp_path: Path) -> None:
    _, pythonpath, _, got, _ = _run(
        tmp_path,
        [str(RUN / "api.sh"), "--reload", "two words"],
        {"PORT": "9123", "CEM_HOST": "127.0.0.1", "PYTHONPATH": "/opt/other"},
    )
    assert got == [*API[:4], "127.0.0.1", "--port", "9123", "--reload", "two words"]
    assert pythonpath == f"{REPO}/src:/opt/other"


@pytest.mark.parametrize("script", ["worker.sh", "scheduler.sh"])
def test_worker_and_scheduler_pass_extra_arguments(tmp_path: Path, script: str) -> None:
    *_, got, _ = _run(tmp_path, [str(RUN / script), "--once"], {})
    assert got[-1] == "--once"


def test_python_m_cem_is_the_cli() -> None:
    done = subprocess.run(
        [sys.executable, "-m", "cem", "ingest", "--help"],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(REPO / "src")},
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert "scheduler" in done.stdout


# ---- App Service WebJobs -------------------------------------------------------------------------


@pytest.fixture(scope="module")
def archives(tmp_path_factory: pytest.TempPathFactory) -> Path:
    out = tmp_path_factory.mktemp("webjobs")
    subprocess.run(  # noqa: S603
        [str(WEBJOBS / "build.sh"), str(out)],
        check=True,
        cwd=out,
        env={**os.environ, "PATH": f"{Path(sys.executable).parent}{os.pathsep}/usr/bin:/bin"},
        timeout=60,
    )
    return out


@pytest.mark.parametrize(("job", "singleton"), [("cem-worker", False), ("cem-scheduler", True)])
def test_webjob_archive(archives: Path, job: str, singleton: bool) -> None:
    with zipfile.ZipFile(archives / f"{job}.zip") as archive:
        assert sorted(archive.namelist()) == ["run.sh", "settings.job"]
        assert (archive.getinfo("run.sh").external_attr >> 16) & stat.S_IXUSR
        assert json.loads(archive.read("settings.job"))["is_singleton"] is singleton


@pytest.mark.parametrize("venv", ["antenv", ".venv", None])
@pytest.mark.parametrize("name", ["worker", "scheduler"])
def test_webjob_runs_the_deployed_script_with_the_apps_python(
    tmp_path: Path, name: str, venv: str | None
) -> None:
    app = tmp_path / "app"  # the app as App Service serves it: somewhere else than the job
    shutil.copytree(RUN, app / "scripts" / "run")
    for script in (app / "scripts" / "run").iterdir():
        script.chmod(0o644)  # a deployment may drop the executable bit
    if venv:
        _fake_python(app / venv / "bin")
    python, pythonpath, pid, got, started = _run(
        tmp_path, ["/bin/sh", str(WEBJOBS / f"cem-{name}" / "run.sh")], {"APP_PATH": str(app)}
    )
    assert got == ["-m", "cem", "ingest", name]
    assert pythonpath == f"{app}/src"
    assert python == str((app / venv / "bin" if venv else tmp_path / "bin") / "python")
    assert pid != started  # a child: run.sh stays to watch for the stop request


_STOPPABLE_PYTHON = """#!/bin/sh
trap 'echo TERM >> "$RECORD"; exit 7' TERM
echo ready > "$RECORD"
if [ -n "${EXIT_NOW:-}" ]; then exit "$EXIT_NOW"; fi
while :; do sleep 0.1; done
"""

SHELLS = [s for s in ("/bin/sh", "/bin/dash", "/bin/bash") if Path(s).exists()]


@contextmanager
def _webjob(
    tmp_path: Path,
    shell: str,
    name: str,
    extra_env: dict[str, str],
    python: str = _STOPPABLE_PYTHON,
) -> Iterator[subprocess.Popen[bytes]]:
    """``run.sh`` of a WebJob, started and waiting, with a python that records the SIGTERM it gets."""
    app = tmp_path / "app"
    shutil.copytree(RUN, app / "scripts" / "run")
    fake = _fake_python(app / "antenv" / "bin")
    fake.write_text(python)
    record = tmp_path / "record"
    env = {"PATH": "/usr/bin:/bin", "RECORD": str(record), "APP_PATH": str(app), **extra_env}
    process = subprocess.Popen(  # noqa: S603
        [shell, str(WEBJOBS / f"cem-{name}" / "run.sh")],
        cwd=tmp_path,
        env=env,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 10
        while not (record.exists() and record.read_text()):
            assert time.monotonic() < deadline, "the job did not start"
            time.sleep(0.02)
        yield process
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=10)


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("name", ["worker", "scheduler"])
def test_webjob_sends_sigterm_when_the_shutdown_file_appears(
    tmp_path: Path, shell: str, name: str
) -> None:
    stop_file = tmp_path / "shutdown"
    env = {"WEBJOBS_SHUTDOWN_FILE": str(stop_file)}
    with _webjob(tmp_path, shell, name, env) as process:
        time.sleep(1.5)
        assert process.poll() is None  # no file, no stop
        stop_file.touch()
        assert process.wait(timeout=10) == 7  # the job's own exit status
    assert (tmp_path / "record").read_text().splitlines() == ["ready", "TERM"]


@pytest.mark.parametrize("shell", SHELLS)
@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
@pytest.mark.parametrize("group", [False, True])
def test_webjob_forwards_a_stop_signal(
    tmp_path: Path, shell: str, sig: signal.Signals, group: bool
) -> None:
    if group and sig == signal.SIGINT:
        pytest.skip("a background job of a shell ignores SIGINT; CEM installs its own handler")
    with _webjob(tmp_path, shell, "worker", {}) as process:
        if group:
            os.killpg(process.pid, sig)
        else:
            process.send_signal(sig)
        assert process.wait(timeout=10) == 7
    lines = (tmp_path / "record").read_text().splitlines()
    if group:
        # The job gets the signal twice: from the group kill and again from run.sh forwarding it. On a slow
        # host the second can arrive while the job's trap is still running and run the trap again.
        assert lines[0] == "ready"
        assert lines[1:] in (["TERM"], ["TERM", "TERM"])
    else:
        assert lines == ["ready", "TERM"]


@pytest.mark.parametrize("shell", SHELLS)
def test_webjob_propagates_the_exit_status_of_a_job_that_ends(tmp_path: Path, shell: str) -> None:
    with _webjob(tmp_path, shell, "scheduler", {"EXIT_NOW": "3"}) as process:
        assert process.wait(timeout=10) == 3


_DEAF_PYTHON = """#!/bin/sh
trap 'echo TERM >> "$RECORD"' TERM
echo "$$" > "$RECORD"
while :; do sleep 0.1; done
"""


@pytest.mark.parametrize("shell", SHELLS)
def test_webjob_kills_a_job_that_ignores_sigterm(tmp_path: Path, shell: str) -> None:
    stop_file = tmp_path / "shutdown"
    env = {"WEBJOBS_SHUTDOWN_FILE": str(stop_file), "CEM_WEBJOB_KILL_AFTER_S": "1"}
    with _webjob(tmp_path, shell, "worker", env, _DEAF_PYTHON) as process:
        stop_file.touch()
        assert process.wait(timeout=8) == 128 + signal.SIGKILL
        pid, *got = (tmp_path / "record").read_text().splitlines()
        assert got == ["TERM"]  # asked first
        with pytest.raises(ProcessLookupError):
            os.kill(int(pid), 0)  # not left behind


def test_webjob_scripts_are_alike_and_kill_before_app_service_does() -> None:
    worker, scheduler = (
        (WEBJOBS / f"cem-{name}" / "run.sh").read_text() for name in ("worker", "scheduler")
    )
    assert scheduler.replace("scheduler", "worker") == worker
    default = int(worker.split("CEM_WEBJOB_KILL_AFTER_S:-")[1].split("}")[0])
    for name in ("worker", "scheduler"):
        settings = json.loads((WEBJOBS / f"cem-{name}" / "settings.job").read_text())
        assert 30 < default < settings["stopping_wait_time"]


def test_the_deploy_guide_code_fences_pair_up() -> None:
    guide = (REPO / "docs" / "deploy-azure-app-service.md").read_text(encoding="utf-8")
    fenced = False
    headings, commands, prose = [], [], []
    for line in guide.splitlines():
        if line.startswith("```"):
            fenced = not fenced
        elif line.startswith("## "):
            assert not fenced, f"heading inside a code block: {line}"
            headings.append(line)
        else:
            (commands if fenced else prose).append(line)
    assert not fenced, "a code block is never closed"
    assert len(headings) == 8
    assert any(
        line.endswith(
            "cem db upgrade   # b0001 the baseline, b0002 the review fixes, b0003 the ticket backlog trigger"
        )
        for line in commands
    )
    assert any("cem db extensions enable" in line for line in commands)
    assert not any(line.startswith("PYTHONPATH=") for line in prose)


def test_webjob_without_app_path_fails_with_a_message(tmp_path: Path) -> None:
    done = subprocess.run(  # noqa: S603
        ["/bin/sh", str(WEBJOBS / "cem-worker" / "run.sh")],
        capture_output=True,
        text=True,
        env={"PATH": "/usr/bin:/bin"},
        cwd=tmp_path,
        timeout=30,
        check=False,
    )
    assert done.returncode != 0
    assert "APP_PATH" in done.stderr
