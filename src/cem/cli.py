"""``cem`` command line: serve the API, run loaders and the job queue, apply migrations.

Exit codes: 0 ok; 1 a run failed (or a confirmation was declined); 2 bad input or configuration;
3 the database is unavailable (cannot connect, timed out; ``database_unavailable``: retry later);
a database error that is not an availability problem (a failing migration, a missing table, a
refused statement) exits 1 as ``database_error`` (with the SQLSTATE and constraint name when the
driver gives them); any other unexpected failure exits 1 as ``unexpected_error`` (the class name
only); 4 transient, try again (``job_busy``: a worker holds the job's row, see
``cem ingest pause``; ``cem ingest start`` and ``parity`` also exit 4 when the queued job they
must merge into stays locked for about 2 seconds). A closed stdout (``| head``) ends an interactive command quietly
with 141 (``--help`` is not covered: click prints it before any command runs). A stderr that is
closed (``2>&-``), whose reader went away or that fails on write (EPIPE, EIO, EBADF, a full
disk) does not change the exit code, also for an exception that escapes a command: its
messages are lost and nothing is printed to stdout instead. Under ``2>&-`` fd 2 is pointed at
/dev/null for the process, so prompts can be answered and ``serve`` starts.
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import enum
import errno
import getpass
import json
import os
import signal
import socket
import ssl
import sys
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

import psycopg
import structlog
import typer
from pydantic import ValidationError
from pydantic_settings.exceptions import SettingsError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine
from typer.core import TyperGroup

from cem import __version__
from cem.audit_actor import person_problem
from cem.config import Settings, get_settings, get_settings_or_exit
from cem.db.errors import db_error_details, is_db_unavailable
from cem.ingestion.errors import IngestError, InvalidJobRequestError, JobBusyError
from cem.ingestion.jobs import ControlAction
from cem.logging import configure_logging, error_fields
from cem.schemas.pagination import InvalidCursorError
from cem.summary.rollup import RollupFailedError

EXIT_OK, EXIT_FAILED, EXIT_BAD_INPUT, EXIT_DB_UNAVAILABLE, EXIT_TRANSIENT = 0, 1, 2, 3, 4
EXIT_TERMINATED = 143  # 128 + SIGTERM
EXIT_BROKEN_PIPE = 141  # 128 + SIGPIPE: what a shell reports for a process killed by a closed pipe

log = structlog.get_logger(__name__)

#: ``service`` of the log lines: the daemon subcommands are services of their own.
SERVICE_CLI, SERVICE_WORKER, SERVICE_SCHEDULER = "cem-cli", "cem-worker", "cem-scheduler"
SERVICE_ROLLUP = "cem-rollup"


def _null_fd(stream: Any) -> None:
    """Point a standard stream's descriptor at /dev/null so the interpreter's final flush cannot
    fail on it again (that would turn the exit code into 120). Best effort: no stream, no fd."""
    with contextlib.suppress(OSError, ValueError, AttributeError, TypeError):
        devnull = os.open(os.devnull, os.O_WRONLY)
        try:
            os.dup2(devnull, stream.fileno())
        finally:
            os.close(devnull)


def _settle(stream: Any) -> None:
    """Flush a standard stream now; when that fails, point its descriptor at /dev/null so the
    flush at interpreter exit cannot fail on the same buffered text (exit 120)."""
    if stream is None:
        return
    try:
        stream.flush()
    except (OSError, ValueError):
        _null_fd(stream)


class _BestEffortStream:
    """``sys.stderr`` for the length of a command: a write or flush that fails with an OSError is
    dropped, never raised. Only that write: the descriptor is left alone, so a daemon whose stderr
    recovers (EAGAIN, a disk that was full) logs again; ``_settle`` decides at the end. Everything
    else is the real stream's."""

    def __init__(self, real: Any) -> None:
        self._real = real

    def write(self, text: str) -> int:
        try:
            self._real.write(text)
        except UnicodeError:
            raise  # the text cannot be encoded: not a stream failure, the caller's to handle
        except (OSError, ValueError):  # ValueError: a closed stream
            pass
        return len(text)

    def writelines(self, lines: Iterable[str]) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        with contextlib.suppress(OSError, ValueError):
            self._real.flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


def _reserve_stderr() -> None:
    """Make sure the process has a stderr before anything else opens a file.

    ``2>&-`` leaves ``sys.stderr`` None and fd 2 free, so the next file opened would take it
    (uvicorn's loop, a prompt, a log file) and any later write to "stderr" would land in it. fd 2
    is pointed at /dev/null and ``sys.stderr`` is a text stream on it, left installed for the
    process (the excepthook and ``input()`` need one). When fd 2 is valid but ``sys.stderr`` is
    None (an embedding), the descriptor is not ours: a /dev/null text stream is used."""
    if sys.stderr is not None:
        return
    try:
        os.fstat(2)
    except OSError:
        fd = os.open(os.devnull, os.O_WRONLY)
        if fd != 2:
            os.dup2(fd, 2)
            os.close(fd)
        sys.stderr = open(2, "w", buffering=1, errors="backslashreplace", closefd=False)  # noqa: SIM115
    else:
        sys.stderr = open(os.devnull, "w")  # noqa: SIM115


def _settle_current() -> None:
    """Exit hook: settle whatever ``sys.stderr`` is now. An exception that escapes a command is
    printed by the excepthook after ``main`` has returned, so only a hook that runs after it (and
    before the interpreter's final flush) can keep that flush from exiting 120."""
    _settle(sys.stderr)


_exit_hook_registered = False


class _CemGroup(TyperGroup):
    """The one place a closed output pipe (``cem ... | head``) ends every interactive command quietly
    with 141, whichever echo hit it (ingest list, the start and parity job line, ...). The daemons
    rarely get here: ``_with_engine`` turns their BrokenPipeError into the logged crash first."""

    def invoke(self, ctx: Any) -> Any:
        try:
            return super().invoke(ctx)
        except BrokenPipeError:
            raise _broken_pipe() from None

    def main(self, *args: Any, **kwargs: Any) -> Any:
        """Run the command with a stderr that cannot raise, then settle the real one.

        A dead stderr (reader gone, ``2>&-``, EIO, a full disk) must not replace the intended exit
        code: not through a write (click's own error printing, rich, logging, a prompt), and not
        through the interpreter's final flush of what is still buffered (that exits 120)."""
        global _exit_hook_registered
        _reserve_stderr()
        if not _exit_hook_registered:
            _exit_hook_registered = True
            atexit.register(_settle_current)
        real = sys.stderr
        sys.stderr = _BestEffortStream(real)
        try:
            return super().main(*args, **kwargs)
        finally:
            sys.stderr = real
            _settle(real)


app = typer.Typer(no_args_is_help=True, help="CEM hub: API, loaders and migrations.", cls=_CemGroup)


@dataclass(slots=True)
class LogOptions:
    """Global logging flags (``cem --log-json -v ingest ...``)."""

    json: bool | None = None  # None: not given
    verbosity: int = 0  # -v +1, -q -1


_log_options = LogOptions()


@app.callback()
def _main(
    log_json: Annotated[
        bool | None,
        typer.Option(
            "--log-json/--no-log-json",
            help="JSON log lines on stderr (default: the setting for the worker and scheduler, "
            "human text for other commands unless CEM_LOG_JSON is set).",
        ),
    ] = None,
    verbose: Annotated[int, typer.Option("--verbose", "-v", count=True, help="More logs.")] = 0,
    quiet: Annotated[int, typer.Option("--quiet", "-q", count=True, help="Fewer logs.")] = 0,
) -> None:
    _log_options.json = log_json
    _log_options.verbosity = verbose - quiet


ingest_app = typer.Typer(no_args_is_help=True, help="Source-system loaders and the job queue.")
summary_app = typer.Typer(no_args_is_help=True, help="Summary tables.")
agent_app = typer.Typer(no_args_is_help=True, help="The read-only agent.")
db_app = typer.Typer(
    no_args_is_help=True, help="Database migrations, optional extensions and the API role."
)
extensions_app = typer.Typer(
    no_args_is_help=True,
    help="Optional extensions (TimescaleDB, pgvector, Apache AGE): the hub runs without them.",
)
api_role_app = typer.Typer(
    no_args_is_help=True,
    help="The least-privilege database role of the API (CEM_API_DATABASE_URL).",
)
seed_app = typer.Typer(
    no_args_is_help=True,
    help="Optional seed data. The baseline seeds only what fits any installation; a pack is an example to copy.",
)
app.add_typer(ingest_app, name="ingest")
app.add_typer(db_app, name="db")
app.add_typer(summary_app, name="summary")
app.add_typer(agent_app, name="agent")
db_app.add_typer(extensions_app, name="extensions")
db_app.add_typer(api_role_app, name="api-role")
db_app.add_typer(seed_app, name="seed")


# Choice lists for typer; tests/unit/test_cli.py keeps them equal to cem.schemas.types.
class StartKind(enum.StrEnum):
    manual = "manual"
    backfill = "backfill"
    shadow = "shadow"


class JobKindFilter(enum.StrEnum):
    scheduled = "scheduled"
    manual = "manual"
    backfill = "backfill"
    shadow = "shadow"
    parity = "parity"


class JobStatusFilter(enum.StrEnum):
    queued = "queued"
    running = "running"
    paused = "paused"
    succeeded = "succeeded"
    failed = "failed"
    cancelled = "cancelled"


class CompareModeOpt(enum.StrEnum):
    payload_hash = "payload_hash"
    projection_hash = "projection_hash"


class DiffKindOpt(enum.StrEnum):
    missing_left = "missing_left"
    missing_right = "missing_right"
    hash_differs = "hash_differs"


def _os_user() -> str:
    try:
        return getpass.getuser()
    except (KeyError, OSError):  # no passwd entry (some containers)
        return "unknown"


_USER = _os_user()

ActorOpt = Annotated[
    str | None,
    typer.Option(
        "--actor",
        help=f"The person acting, recorded as 'cli/<person>' in the audit log (default: {_USER}).",
    ),
]
JsonOpt = Annotated[bool, typer.Option("--json", help="Print JSON instead of text.")]
YesOpt = Annotated[bool, typer.Option("--yes", "-y", help="Do not ask for confirmation.")]


#: The ``cem.actor`` label of a read-only command's transaction (jobs, status, controls,
#: parity-show, parity-diffs): it writes nothing, so it names no person and never validates the OS
#: user (a user name that is not a valid actor must not break reading).
_READ_ACTOR = "cli"


def _echo_err(text: str) -> None:
    """Print an error line to stderr, best effort: whatever is wrong with stderr (a closed pipe, a
    closed descriptor, EIO, a full disk) must never replace the exit code the caller is about to
    raise. With no stderr at all the line is skipped, never printed to stdout."""
    try:
        typer.echo(text, err=True)
    except UnicodeError:
        raise
    except (OSError, ValueError):
        _null_fd(sys.stderr)


def _actor(person: str | None) -> str:
    """The audit actor for a CLI command: ``cli/<person>`` (the OS user unless --actor is given).

    The person follows the API's rules (``cem.actor``): not blank, no control characters, at most
    ``200 - len("cli") - 1`` characters. A bad value exits 2 (never clipped, never echoed)."""
    who = _USER if person is None else person.strip()  # an explicit blank is refused, not defaulted
    name = who.removeprefix("cli/").strip()  # "cli/ x" is "x", not " x"
    problem = person_problem(name, "cli")
    if problem:
        _echo_err(f"error: invalid_actor: --actor {problem}")
        raise typer.Exit(EXIT_BAD_INPUT)
    return f"cli/{name}"


def _check_args(**named: str | None) -> None:
    """The API's rules for a caller-supplied string (at most 100 characters, no control characters,
    so an invalid UTF-8 argument is refused too), before anything is echoed or sent to the
    database. Exits 2; the message never quotes the value."""
    from cem.ingestion import service

    try:
        for label, value in named.items():
            service.check_text(label, value)
    except InvalidJobRequestError as exc:
        _echo_err(f"error: {exc.code}: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc


def _echo_started(r: Any) -> None:
    merged = f" merged={','.join(r.merged_fields)}" if r.merged_fields else ""
    typer.echo(
        f"job={r.job_id} status={r.status} created={r.created} coalesced={r.coalesced}{merged}"
    )


def _echo_json(value: Any) -> None:
    typer.echo(json.dumps(value, indent=2, default=str))


def _log_level(settings: Settings) -> str:
    v = _log_options.verbosity
    if v > 0:
        return "DEBUG"
    if v == -1:
        return "WARNING"
    if v < -1:
        return "ERROR"
    return settings.log_level


def _log_json(settings: Settings, daemon: bool) -> bool:
    """The flag wins. Without it a daemon follows the setting (JSON by default); an interactive
    command logs human text unless the operator set CEM_LOG_JSON on purpose."""
    if _log_options.json is not None:
        return _log_options.json
    if daemon or "log_json" in settings.model_fields_set:
        return settings.log_json
    return False


def _instance() -> str:
    return f"{socket.gethostname()}:{os.getpid()}"


def _configure(settings: Settings, service: str, instance: str | None = None) -> None:
    configure_logging(
        _log_level(settings),
        _log_json(settings, service != SERVICE_CLI),
        service=service,
        version=__version__,
        environment=settings.environment,
        instance=instance or _instance(),
        stream=sys.stderr,  # stdout carries results only
    )


def _setup(service: str = SERVICE_CLI, instance: str | None = None) -> Settings:
    settings = get_settings_or_exit()
    _configure(settings, service, instance)
    from cem.ingestion.registry import SourceModuleError, load_sources

    try:
        load_sources()
    except SourceModuleError as exc:
        _echo_err(f"error: invalid configuration: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    return settings


def _db_unavailable(exc: BaseException, daemon: str | None = None) -> typer.Exit:
    """Exit 3. The daemons report it as their crash (FATAL); other commands as an ERROR event."""
    fields = error_fields(exc, error_code="database_unavailable")
    if daemon:  # log first: the crash event must exist even if the echo cannot be written
        log.critical(f"{daemon}_crashed", **fields, exc_info=exc)
    else:
        log.error("database_unavailable", **fields, exc_info=exc)
    _echo_err(f"error: database_unavailable: {type(exc).__name__}")
    return typer.Exit(EXIT_DB_UNAVAILABLE)


def _db_error(exc: BaseException, daemon: str | None = None) -> typer.Exit:
    """Exit 1 for a database error that is not an availability problem (retrying will not help).

    The line names the class and, when the driver gives them, the SQLSTATE and the constraint
    (``IntegrityError [23514] load_batch_check``): which rule failed, never the server's message
    or detail, which can quote row values."""
    sqlstate, constraint = db_error_details(exc)
    suffix = "".join(
        part
        for part in (f" [{sqlstate}]" if sqlstate else "", f" {constraint}" if constraint else "")
    )
    extra = {k: v for k, v in (("sqlstate", sqlstate), ("constraint", constraint)) if v}
    fields = error_fields(exc, error_code="database_error")
    if daemon:  # log first: the crash event must exist even if the echo cannot be written
        log.critical(f"{daemon}_crashed", **fields, **extra, exc_info=exc)
    else:
        log.error("database_error", **fields, **extra, exc_info=exc)
    _echo_err(f"error: database_error: {type(exc).__name__}{suffix}")
    return typer.Exit(EXIT_FAILED)


def _broken_pipe() -> typer.Exit:
    """The reader of our output went away (``cem ... | head``): not a failure, and never a database
    outage. Quiet, with the conventional status. stdout and stderr are each pointed at /dev/null
    (independently, whichever is missing is skipped) so the interpreter's final flush does not fail
    a second time."""
    _null_fd(sys.stdout)
    _null_fd(sys.stderr)
    return typer.Exit(EXIT_BROKEN_PIPE)


#: errno values of a network that cannot be reached (not a ConnectionError subclass).
_UNREACHABLE = frozenset({errno.ENETUNREACH, errno.ENETDOWN, errno.EHOSTUNREACH, errno.EHOSTDOWN})


def _is_connect_error(exc: OSError) -> bool:
    """An OSError that is the database connection failing (refused, reset, timed out, name not
    found, TLS), as opposed to a local one (the output stream, a file)."""
    return (
        isinstance(
            exc, ConnectionError | TimeoutError | socket.gaierror | socket.herror | ssl.SSLError
        )
        or exc.errno in _UNREACHABLE
    )


def _unexpected(exc: BaseException, daemon: str | None, event: str) -> typer.Exit:
    """Exit 1 for any failure that is not classified: the class name only (the message can carry
    part of the database URL or a source value)."""
    if daemon is None:
        log.error(event, **error_fields(exc, error_code="unexpected_error"), exc_info=exc)
        _echo_err(f"error: unexpected_error: {type(exc).__name__}")
    else:
        log.critical(
            f"{daemon}_crashed", **error_fields(exc, error_code=f"{daemon}_crashed"), exc_info=exc
        )
    return typer.Exit(EXIT_FAILED)


def _db_failure(
    exc: BaseException, daemon: str | None = None, event: str = "cli_failed"
) -> typer.Exit:
    """The same classification as the API: unreachable or timed out -> exit 3, else exit 1. A closed
    output pipe is neither, and an OSError that is not the connection failing (a full disk, a
    permission error) is an unexpected error, not a database outage."""
    if isinstance(exc, BrokenPipeError):
        # Quiet only for an interactive command; a daemon logs its crash event (never a database
        # outage: a BrokenPipeError is a ConnectionError, so it must not reach the check below).
        return _broken_pipe() if daemon is None else _unexpected(exc, daemon, event)
    if isinstance(exc, OSError):
        if _is_connect_error(exc):
            return _db_unavailable(exc, daemon)
        return _unexpected(exc, daemon, event)
    if is_db_unavailable(exc):
        return _db_unavailable(exc, daemon)
    return _db_error(exc, daemon)


def _is_db_down(exc: BaseException) -> bool:
    """``_db_failure`` would answer exit 3 for ``exc``."""
    if isinstance(exc, OSError):
        return not isinstance(exc, BrokenPipeError) and _is_connect_error(exc)
    return is_db_unavailable(exc)


def _with_engine[T](
    settings: Settings, fn: Callable[[AsyncEngine], Awaitable[T]], *, daemon: str | None = None
) -> T:
    """Run ``fn`` with an engine. ``daemon`` (``worker`` / ``scheduler``) turns an unexpected
    failure into a structured FATAL ``<daemon>_crashed`` event and exit 1."""
    from cem.db.engine import create_engine

    async def _go() -> T:
        engine = create_engine(settings)
        try:
            return await fn(engine)
        finally:
            await engine.dispose()

    try:
        return asyncio.run(_go())
    except JobBusyError as exc:  # transient: the same call may work in a moment
        _echo_err(f"error: {exc.code}: {exc}")
        raise typer.Exit(EXIT_TRANSIENT) from exc
    except IngestError as exc:
        _echo_err(f"error: {exc.code}: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    except InvalidCursorError as exc:
        _echo_err("error: invalid_cursor: use a next_cursor printed by this command")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    except ValidationError as exc:
        # Field names only: never the values that failed.
        names = sorted({".".join(str(p) for p in e["loc"]) for e in exc.errors()})
        _echo_err(f"error: invalid_input: {', '.join(names)}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    except typer.Exit:
        raise
    except RollupFailedError as exc:
        # A rollup pass reports its tables' failures together: all of them the database being
        # unreachable is exit 3 (retry later) as for any other command, else exit 1.
        if exc.causes and all(_is_db_down(c) for c in exc.causes):
            raise _db_failure(exc.causes[0], daemon) from exc
        raise _unexpected(exc, daemon, "cli_failed") from exc
    except (SQLAlchemyError, OSError) as exc:
        # Class name only: the message can carry the connection URL or SQL parameters.
        raise _db_failure(exc, daemon) from exc
    except Exception as exc:
        # Value-free: a bare re-raise prints the exception message, which can quote part of the
        # database URL (a password) or a source value.
        raise _unexpected(exc, daemon, "cli_failed") from exc


def _stop_event() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)  # Unix only: the daemons run in Linux containers
    return stop


@app.command()
def serve(
    host: str = typer.Option("127.0.0.1", help="Bind address."),
    port: int = typer.Option(8000, help="Bind port."),
    reload: bool = typer.Option(False, help="Auto-reload (development)."),
) -> None:
    """Run the API with uvicorn."""
    import uvicorn

    uvicorn.run(
        "cem.main:create_app",
        factory=True,
        host=host,
        port=port,
        reload=reload,
        log_config=None,  # cem.logging owns the configuration
        access_log=False,  # RequestContextMiddleware writes the access line
    )


@ingest_app.command("list")
def ingest_list(as_json: JsonOpt = False) -> None:
    """List registered loaders."""
    from cem.ingestion.registry import SourceModuleError, all_loaders, load_sources

    # config-free: a missing or invalid configuration lists the built-in loaders only (never a traceback or a value)
    try:
        modules: list[str] | None = get_settings().source_modules()
    except (ValidationError, SettingsError):
        modules = []
        _echo_err("note: adopter source modules not loaded: invalid configuration")
    try:
        load_sources(modules=modules)
    except SourceModuleError as exc:
        _echo_err(f"error: invalid configuration: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    loaders = all_loaders()
    if as_json:
        _echo_json(
            [
                {
                    "source_system": c.source_system,
                    "entity": c.entity,
                    "load_kind": c.load_kind,
                    "loader": c.__name__,
                }
                for c in loaders
            ]
        )
        return
    for cls in loaders:
        typer.echo(f"{cls.source_system}\t{cls.entity}\t{cls.load_kind}\t{cls.__name__}")


def _terminated_outcome(progress: Any) -> str:
    """What happened to the job of an ``ingest run`` that SIGTERM stopped (value-free)."""
    if progress.job_id is None:
        return "before the job was started; check `cem ingest jobs` for a job it may have created"
    if progress.released:
        return f"job {progress.job_id} was returned to the queue"
    if progress.not_ours:
        return f"job {progress.job_id} is no longer held by this run (a worker has it)"
    return f"job {progress.job_id} was left to its lease (a worker reclaims it)"


@ingest_app.command("run")
def ingest_run(source_system: str, entity: str, actor: ActorOpt = None) -> None:
    """Run one loader once, in this process, as a manual job it owns (so a worker never runs the
    feed's lane at the same time). Refused (exit 2, naming the job, nothing done) while any job of
    the feed's delta lane is queued, running or paused. Ends the job: failed after a failed run (exit
    1), queued again after Ctrl-C (a worker resumes it from its checkpoint)."""
    from cem.ingestion.registry import UnknownLoaderError, get_loader
    from cem.ingestion.service import ManualProgress, run_manual_job
    from cem.ingestion.session import SessionPool

    _check_args(source_system=source_system, entity=entity)
    settings = _setup()
    who = _actor(actor)
    try:
        loader_cls = get_loader(source_system, entity)
    except UnknownLoaderError as exc:
        _echo_err(f"error: {exc.args[0]}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc

    async def _run(engine: AsyncEngine) -> int:
        pool = SessionPool(settings)
        progress = ManualProgress()
        work = asyncio.ensure_future(
            run_manual_job(
                engine,
                who,
                loader_cls(),
                pool.session_for(loader_cls),
                batch_size=settings.ingest_batch_size,
                progress=progress,
            )
        )
        terminated = False

        def _terminate() -> None:
            # SIGINT cancels this task (asyncio.run) and so the run; SIGTERM cancels the run the
            # same way, so the job is released instead of waiting for its lease to expire. Only the
            # run is cancelled, and only once: a repeat, or a signal after the run ended (cleanup),
            # must not interrupt the release or the report.
            nonlocal terminated
            if terminated or work.done():
                return
            terminated = True
            work.cancel()

        try:
            asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, _terminate)
        except (NotImplementedError, RuntimeError):  # Windows, or not the main thread
            log.debug("sigterm_handler_not_installed", command="ingest_run")
        try:
            result = await work
        except asyncio.CancelledError:
            if not terminated:
                raise
            _echo_err(f"error: terminated: {_terminated_outcome(progress)}")
            return EXIT_TERMINATED
        except Exception as exc:
            if not terminated:
                raise
            # The release itself failed (the database went away during shutdown): say what is known.
            log.error("manual_run_release_failed", **error_fields(exc), exc_info=exc)
            _echo_err(f"error: terminated: {_terminated_outcome(progress)}")
            return EXIT_TERMINATED
        finally:
            await pool.aclose()
        typer.echo(
            f"batch={result.load_batch_id} status={result.status} received={result.rows_received} "
            f"changed={result.rows_changed} rejected={result.rows_rejected}"
            + (f" error={result.error}" if result.error else "")
        )
        return EXIT_OK if result.status == "succeeded" else EXIT_FAILED

    code = _with_engine(settings, _run)
    if code:
        raise typer.Exit(code)


@ingest_app.command("scheduler")
def ingest_scheduler(once: bool = typer.Option(False, help="One tick, then exit.")) -> None:
    """Enqueue a scheduled job for every due feed (loops until SIGINT/SIGTERM)."""
    from cem.ingestion.scheduler import run_scheduler

    settings = _setup(SERVICE_SCHEDULER)

    async def _go(engine: AsyncEngine) -> None:
        await run_scheduler(engine, settings, once=once, stop=_stop_event())

    _with_engine(settings, _go, daemon="scheduler")


class RollupTable(enum.StrEnum):
    ticket_daily = "ticket_daily"
    alert_daily = "alert_daily"
    alert_step_daily = "alert_step_daily"


@summary_app.command("rollup")
def summary_rollup(
    table: Annotated[
        RollupTable | None, typer.Option(help="One table only (default: all).")
    ] = None,
    loop: Annotated[
        bool,
        typer.Option("--loop", help="Repeat every CEM_ROLLUP_INTERVAL_S until SIGINT/SIGTERM."),
    ] = False,
) -> None:
    """Build the daily summary tables (ticket, alert, alert step) and mark each built day complete."""
    from cem.summary.rollup import rollup_loop, rollup_pass

    settings = get_settings_or_exit()
    _configure(settings, SERVICE_ROLLUP if loop else SERVICE_CLI)
    only = table.value if table else None

    async def _go(engine: AsyncEngine) -> None:
        if loop:
            await rollup_loop(engine, settings, _stop_event(), only=only)
        else:
            await rollup_pass(engine, settings, only=only)

    _with_engine(settings, _go, daemon="rollup" if loop else None)


@ingest_app.command("worker")
def ingest_worker(
    concurrency: int = typer.Option(1, min=1, help="Bundles (jobs groups) run at once."),
    once: bool = typer.Option(False, help="Drain the jobs due now, then exit."),
) -> None:
    """Claim and run due jobs (loops until SIGINT/SIGTERM)."""
    from cem.ingestion.session import SessionPool
    from cem.ingestion.worker import Worker, new_worker_id

    worker_id = new_worker_id()
    settings = _setup(SERVICE_WORKER, instance=worker_id)

    async def _go(engine: AsyncEngine) -> None:
        worker = Worker(engine, settings, SessionPool(settings), worker_id=worker_id)
        try:
            worker.check_pool_size(concurrency)
        except ValueError as exc:
            _echo_err(f"error: pool_too_small: {exc}")
            raise typer.Exit(EXIT_BAD_INPUT) from exc
        await worker.run(concurrency, once=once, stop=_stop_event())

    _with_engine(settings, _go, daemon="worker")


@ingest_app.command("start")
def ingest_start(
    source_system: str,
    entity: str,
    kind: StartKind = typer.Option(StartKind.manual, help="Job kind."),
    from_watermark: str | None = typer.Option(
        None, help="Override the start point (manual/shadow)."
    ),
    window_from: datetime | None = typer.Option(
        None, "--from", help="Backfill start (with offset)."
    ),
    window_to: datetime | None = typer.Option(None, "--to", help="Backfill end, exclusive."),
    actor: ActorOpt = None,
) -> None:
    """Enqueue a job. An equivalent active job for the feed absorbs it (coalescing); a different
    one is refused (conflicting_active_job)."""
    from cem.ingestion import service

    settings = _setup()
    who = _actor(actor)

    async def _go(engine: AsyncEngine) -> service.StartResult:
        return await service.start_job(
            engine, who, kind=kind.value, source_system=source_system, entity=entity,
            start_watermark=from_watermark, window_from=window_from, window_to=window_to,
            max_attempts=settings.ingest_max_attempts,
        )  # fmt: skip

    r = _with_engine(settings, _go)
    _echo_started(r)


@ingest_app.command("parity")
def ingest_parity(
    source_system: str = typer.Argument(..., help="LEFT feed's source system."),
    entity: str = typer.Argument(..., help="LEFT feed's entity."),
    left_shadow: int | None = typer.Option(None, help="Left side = this shadow job."),
    right_shadow: int | None = typer.Option(None, help="Right side = this shadow job."),
    right_system: str | None = typer.Option(None, help="Right side = this feed's current state."),
    right_entity: str | None = typer.Option(None),
    mode: CompareModeOpt = typer.Option(CompareModeOpt.payload_hash, help="Compare mode."),
    key_map: str | None = typer.Option(None, help="Registered key map name."),
    actor: ActorOpt = None,
) -> None:
    """Enqueue a parity comparison (left defaults to the feed's current state)."""
    from cem.ingestion import service

    settings = _setup()

    async def _go(engine: AsyncEngine) -> service.StartResult:
        spec = service.ParitySpec(
            service.SideSpec(source_system, entity, left_shadow),
            service.SideSpec(right_system, right_entity, right_shadow),
            mode.value,
            key_map,
        )
        return await service.start_job(
            engine, _actor(actor), kind="parity", source_system=source_system,
            entity=entity, parity=spec, max_attempts=settings.ingest_max_attempts,
        )  # fmt: skip

    r = _with_engine(settings, _go)
    _echo_started(r)


@ingest_app.command("jobs")
def ingest_jobs(
    status: JobStatusFilter | None = typer.Option(None, help="Only this status."),
    kind: JobKindFilter | None = typer.Option(None, help="Only this kind."),
    source_system: str | None = typer.Option(None, help="Only this source system."),
    entity: str | None = typer.Option(None, help="Only this entity."),
    limit: int = typer.Option(20, min=1, max=500),
    cursor: str | None = typer.Option(None, help="next_cursor of the previous page."),
    as_json: JsonOpt = False,
) -> None:
    """List recent jobs, newest first (keyset-paged; text mode prints the next cursor as the last stdout line)."""
    from cem.db.transaction import transaction
    from cem.repositories import ingest as repo

    _check_args(source_system=source_system, entity=entity)
    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        async with transaction(engine, _READ_ACTOR) as conn:
            page = await repo.list_jobs(
                conn,
                status=status.value if status else None,
                kind=kind.value if kind else None,
                source_system=source_system,
                entity=entity,
                limit=limit,
                cursor=cursor,
            )
        if as_json:
            _echo_json(page.model_dump(mode="json"))
            return
        for j in page.items:
            typer.echo(
                f"{j.job_id}\t{j.kind}\t{j.source_system}/{j.entity}\t{j.status}"
                f"\tpages={j.pages_done}\trows={j.rows_done}\tattempts={j.attempts}/{j.max_attempts}"
                + (f"\tparity={j.parity_id}" if j.parity_id is not None else "")
            )
        if page.next_cursor:
            typer.echo(f"next_cursor={page.next_cursor}")

    _with_engine(settings, _go)


@ingest_app.command("status")
def ingest_status_cmd(as_json: JsonOpt = False) -> None:
    """Queue summary (JSON either way; --json is accepted for symmetry)."""
    from cem.db.transaction import transaction
    from cem.repositories import ingest as repo

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        async with transaction(engine, _READ_ACTOR) as conn:
            s = await repo.ingest_status(conn)
        typer.echo(s.model_dump_json(indent=2))

    _with_engine(settings, _go)


@ingest_app.command("parity-show")
def ingest_parity_show(
    parity_id: int | None = typer.Argument(None, help="Parity run id."),
    job: int | None = typer.Option(None, "--job", help="Look the run up by its parity job id."),
    as_json: JsonOpt = False,
) -> None:
    """Show a parity run's summary, by parity id or by the id of its job."""
    from cem.db.transaction import transaction
    from cem.repositories import ingest as repo

    if (parity_id is None) == (job is None):
        raise typer.BadParameter("give exactly one of PARITY_ID or --job JOB_ID")
    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        async with transaction(engine, _READ_ACTOR) as conn:
            run = (
                await repo.get_parity_by_job(conn, job)
                if job is not None
                else await repo.get_parity(conn, parity_id or 0)
            )
        if run is None:
            _echo_err("error: parity_not_found: no such parity run")
            raise typer.Exit(EXIT_BAD_INPUT)
        if as_json:
            _echo_json(run.model_dump(mode="json"))
            return
        for name, value in run.model_dump(mode="json").items():
            typer.echo(f"{name}={value}")

    _with_engine(settings, _go)


@ingest_app.command("parity-diffs")
def ingest_parity_diffs(
    parity_id: int = typer.Argument(..., help="Parity run id."),
    kind: DiffKindOpt | None = typer.Option(None, help="Only this kind of difference."),
    limit: int = typer.Option(100, min=1, max=500),
    cursor: str | None = typer.Option(None, help="next_cursor of the previous page."),
    as_json: JsonOpt = False,
) -> None:
    """List a parity run's differences (keyset-paged; text mode prints the next cursor as the last stdout line)."""
    from cem.db.transaction import transaction
    from cem.repositories import ingest as repo

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        async with transaction(engine, _READ_ACTOR) as conn:
            run = await repo.get_parity(conn, parity_id)
            if run is None:
                _echo_err("error: parity_not_found: no such parity run")
                raise typer.Exit(EXIT_BAD_INPUT)
            rows, next_cursor = await repo.list_diffs(
                conn, parity_id, kind.value if kind else None, limit, cursor
            )
        if as_json:
            _echo_json(
                {
                    "compare_mode": run.compare_mode,
                    "items": [r.model_dump(mode="json") for r in rows],
                    "limit": limit,
                    "next_cursor": next_cursor,
                }
            )
            return
        for r in rows:
            typer.echo(
                f"{r.parity_diff_id}\t{r.diff_kind}\tleft={r.left_key}\tright={r.right_key}"
                f"\tleft_hash={r.left_hash}\tright_hash={r.right_hash}"
            )
        if next_cursor:
            typer.echo(f"next_cursor={next_cursor}")

    _with_engine(settings, _go)


def _confirm(question: str, yes: bool) -> None:
    if not yes:
        typer.confirm(question, abort=True)  # declined: "Aborted!", exit 1


def _control(action: ControlAction, job_id: int, actor: str | None) -> None:
    from cem.ingestion import service

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        job = await service.control_job(engine, _actor(actor), job_id, action)
        typer.echo(f"job={job.job_id} status={job.status} control_request={job.control_request}")

    _with_engine(settings, _go)


@ingest_app.command("pause")
def ingest_pause(job_id: int, actor: ActorOpt = None) -> None:
    """Pause a job (a running job pauses between pages; refused for parity jobs). Exits 4 with
    job_busy when a worker holds the job's row (retried for about 6 seconds first): try again."""
    _control("pause", job_id, actor)


@ingest_app.command("resume")
def ingest_resume(job_id: int, actor: ActorOpt = None) -> None:
    """Resume a paused job from its checkpoint."""
    _control("resume", job_id, actor)


@ingest_app.command("cancel")
def ingest_cancel(job_id: int, actor: ActorOpt = None, yes: YesOpt = False) -> None:
    """Cancel a job (a running job stops between pages). Final: asks first unless --yes."""
    _confirm(f"Cancel job {job_id}? A cancelled job cannot be resumed.", yes)
    _control("cancel", job_id, actor)


@ingest_app.command("controls")
def ingest_controls(
    job_id: int,
    limit: int = typer.Option(100, min=1, max=500),
    cursor: str | None = typer.Option(None, help="next_cursor of the previous page."),
    as_json: JsonOpt = False,
) -> None:
    """Show a job's pause / resume / cancel / merge history, oldest first (keyset-paged; text mode
    prints at, action, outcome, actor, error_code, request_id and the changed field names of a
    merge, then the next cursor as the last stdout line; --json prints the API's {job_id, items,
    next_cursor})."""
    from cem.db.transaction import transaction
    from cem.repositories import ingest as repo
    from cem.schemas.ingest import JobControlList

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        async with transaction(engine, _READ_ACTOR) as conn:
            if await repo.get_job(conn, job_id) is None:
                _echo_err("error: job_not_found: no such job")
                raise typer.Exit(EXIT_BAD_INPUT)
            rows, next_cursor = await repo.list_job_controls(
                conn, job_id, limit=limit, cursor=cursor
            )
        if as_json:
            page = JobControlList(job_id=job_id, items=rows, next_cursor=next_cursor)
            _echo_json(page.model_dump(mode="json"))
            return
        for r in rows:
            typer.echo(
                f"{r.at:%Y-%m-%d %H:%M:%S}\t{r.action}\t{r.outcome}\t{r.actor}"
                f"\t{r.error_code or '-'}\t{r.request_id or '-'}"
                f"\t{','.join(r.changed_fields) if r.changed_fields else '-'}"
            )
        if next_cursor:
            typer.echo(f"next_cursor={next_cursor}")

    _with_engine(settings, _go)


@ingest_app.command("purge-seen")
def ingest_purge_seen(actor: ActorOpt = None) -> None:
    """Purge the scratch keys of finished full_compare runs (a paused job keeps them) and the
    scratch key pairs of ended parity runs (a running run keeps them)."""
    from cem.ingestion.scheduler import PURGE_BATCH, purge_full_compare_seen, purge_parity_pairs

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        who = _actor(actor)
        n = await purge_full_compare_seen(engine, PURGE_BATCH, who)
        typer.echo(f"purged {n} full_compare seen keys")
        pairs = await purge_parity_pairs(engine, PURGE_BATCH, who)
        typer.echo(f"purged {pairs} parity scratch pairs")

    _with_engine(settings, _go)


@ingest_app.command("purge-shadow")
def ingest_purge_shadow(
    days: int | None = typer.Option(
        None, min=30, help="Retention in days (default: setting, >= 30)."
    ),
    actor: ActorOpt = None,
) -> None:
    """Drop the shadow hashes of shadow jobs finished more than the retention ago: detach and drop
    each job's partition (job history is kept forever). Safe to re-run; it resumes an interrupted
    purge."""
    from cem.ingestion.scheduler import purge_shadow

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        n = await purge_shadow(engine, days or settings.shadow_retention_days, _actor(actor))
        typer.echo(f"purged about {n} shadow rows")

    _with_engine(settings, _go)


@ingest_app.command("feed-pause")
def ingest_feed_pause(
    source_system: str,
    entity: str,
    until: datetime | None = typer.Option(
        None, help="Pause until (with offset); omit = switch off."
    ),
    actor: ActorOpt = None,
    yes: YesOpt = False,
) -> None:
    """Pause a feed: the scheduler skips it. Without --until it is switched off until resumed,
    which asks first unless --yes."""
    from cem.ingestion import service

    _check_args(source_system=source_system, entity=entity)  # before the prompt echoes them
    if until is None:
        _confirm(
            f"Switch off {source_system}/{entity} until it is resumed (no --until given)?", yes
        )
    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        await service.pause_feed(engine, _actor(actor), source_system, entity, until)
        typer.echo("paused")

    _with_engine(settings, _go)


@ingest_app.command("feed-resume")
def ingest_feed_resume(source_system: str, entity: str, actor: ActorOpt = None) -> None:
    """Resume a feed."""
    from cem.ingestion import service

    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        await service.resume_feed(engine, _actor(actor), source_system, entity)
        typer.echo("resumed")

    _with_engine(settings, _go)


def _alembic_ini() -> Path:
    """The ``alembic.ini`` shipped next to the package (repository root), never the current
    directory's: a stray ``alembic.ini`` in the working directory must not be run."""
    path = Path(__file__).resolve().parents[2] / "alembic.ini"
    if not path.is_file():
        raise typer.BadParameter("alembic.ini not found next to the cem package (source checkout)")
    return path


@agent_app.command("ask")
def agent_ask(
    question: Annotated[str, typer.Argument(help="A question in plain words.")],
) -> None:
    """Ask the read-only agent; prints {"text", "messages"} (A2UI messages) as JSON."""
    from cem.agent import service
    from cem.agent.loop import AgentLoopError
    from cem.api.v1.agent import AskRequest
    from cem.llm.openrouter import OpenRouterError

    try:  # the API's rules for the text (1 to 1000 characters, no control characters)
        asked = AskRequest(question=question).question
    except ValidationError as exc:
        _echo_err("error: invalid_input: question")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    settings = get_settings_or_exit()
    _configure(settings, SERVICE_CLI)
    try:
        result = asyncio.run(service.ask(settings, asked))
    except service.AgentNotConfiguredError as exc:
        _echo_err("error: agent_not_configured: missing " + ", ".join(exc.missing))
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    except (OpenRouterError, AgentLoopError) as exc:
        # class name only: never the prompt, the key or a response
        _echo_err(f"error: agent_upstream_error: {type(exc).__name__}")
        raise typer.Exit(EXIT_FAILED) from exc
    except Exception as exc:
        raise _unexpected(exc, None, "cli_failed") from exc
    _echo_json(result)


@db_app.command("upgrade")
def db_upgrade(revision: str = typer.Argument("head", help="Target revision.")) -> None:
    """Apply migrations (alembic upgrade)."""
    from alembic import command
    from alembic.config import Config
    from alembic.util import CommandError

    settings = get_settings_or_exit()  # a bad configuration exits 2 here, before alembic reads it
    _configure(settings, SERVICE_CLI)
    cfg = Config(str(_alembic_ini()))
    try:
        command.upgrade(cfg, revision)
    except CommandError as exc:
        # Alembic's own refusal (unknown revision, multiple heads, ...): its message names
        # revisions, never the connection URL or a value.
        _echo_err(f"error: migration_error: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    except (SQLAlchemyError, psycopg.Error, OSError) as exc:
        # psycopg.Error: the migrations run their SQL on the raw driver cursor, so a failing guard
        # (RaiseException) or a lock_timeout (LockNotAvailable) is not wrapped by SQLAlchemy. Only
        # the class is printed: the server message can hold DETAIL / CONTEXT.
        raise _db_failure(exc, event="db_upgrade_failed") from exc
    except Exception as exc:
        # Anything else (for example a URL parse error raised inside alembic's env): class only.
        raise _unexpected(exc, None, "db_upgrade_failed") from exc


@extensions_app.command("enable")
def db_extensions_enable(
    names: Annotated[
        list[str] | None,
        typer.Argument(
            help="timescaledb, vector and/or age, in any case (default: all three). Already enabled ones are skipped."
        ),
    ] = None,
) -> None:
    """Create the optional extensions on a server that has them (CREATE EXTENSION IF NOT EXISTS).

    Not a migration: the schema version does not change and nothing in the schema uses them. All requested
    extensions are created in one transaction; if the server lacks one, the error names what is missing and
    nothing is created."""
    from cem.db import extensions

    try:
        wanted = extensions.choose(names or [])
    except ValueError as exc:
        _echo_err(f"error: invalid_input: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        try:
            done = await extensions.enable(engine, wanted)
        except extensions.ExtensionsUnavailableError as exc:
            _echo_err(f"error: extension_unavailable: {exc}")
            raise typer.Exit(EXIT_BAD_INPUT) from exc
        for name, created in done:
            typer.echo(f"{name}: {'enabled' if created else 'already enabled'}")

    _with_engine(settings, _go)


@api_role_app.command("grant")
def db_api_role_grant(
    role: Annotated[str, typer.Argument(help="An existing database role (the API's login).")],
    print_sql: Annotated[
        bool,
        typer.Option(
            "--print", help="Print the SQL instead of running it (no database connection)."
        ),
    ] = False,
) -> None:
    """Grant the API role the rights its routes need (and nothing else), in one transaction.

    Run it with the OWNER's CEM_DATABASE_URL, after `cem db upgrade`. It creates no role and no password
    (the operator does), can be repeated, and never grants DDL, TRUNCATE or anything on fin, summary or
    the record tables. It converges: it first revokes everything the owner granted the role in core, landing,
    fin and summary, so privileges the owner added by hand are removed (see --print). Then set CEM_API_DATABASE_URL for the
    API to that role."""
    from cem.db import roles

    try:
        roles.validate_role(role)
    except roles.InvalidRoleError as exc:
        _echo_err(f"error: invalid_input: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    if print_sql:
        typer.echo(roles.render_sql(role), nl=False)
        return
    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        try:
            revoked, granted = await roles.grant(engine, role)
        except roles.RoleNotFoundError as exc:
            _echo_err(f"error: role_not_found: {exc}")
            raise typer.Exit(EXIT_BAD_INPUT) from exc
        except roles.InvalidRoleError as exc:
            _echo_err(f"error: invalid_input: {exc}")
            raise typer.Exit(EXIT_BAD_INPUT) from exc
        typer.echo(f"api role {role}: {revoked} revoke and {granted} grant statements applied")

    _with_engine(settings, _go)


@seed_app.command("example")
def db_seed_example(
    print_sql: Annotated[
        bool,
        typer.Option("--print", help="Print the SQL of the pack and exit; touches no database."),
    ] = False,
    actor: ActorOpt = None,
) -> None:
    """Apply the example seed pack (seeds/example/*.sql): sample team functions, units, cost categories.

    An example to copy and edit, not something the schema needs; the baseline seeds only what fits any
    installation. Idempotent (INSERT ... ON CONFLICT DO NOTHING), so it can be run again. All files are
    applied in ONE transaction (all or none)."""
    from cem.db import seeds

    try:
        if print_sql:
            who_print = _actor(actor) if actor is not None else seeds.PSQL_ACTOR
            typer.echo(seeds.pack_sql(actor=who_print), nl=False)
            return
        seeds.pack_files()  # a missing pack is refused before anything connects
    except seeds.SeedPackNotFoundError as exc:
        _echo_err(f"error: seed_pack_not_found: {exc}")
        raise typer.Exit(EXIT_BAD_INPUT) from exc
    who = _actor(actor)
    settings = _setup()

    async def _go(engine: AsyncEngine) -> None:
        applied = await seeds.apply(engine, who)
        typer.echo(f"example: {applied} files applied")

    _with_engine(settings, _go)
