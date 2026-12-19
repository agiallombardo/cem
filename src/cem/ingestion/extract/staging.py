"""dlt staging: extract a feed into dataset ``dlt_raw`` and read one load back.

The destination is never chosen here: dlt resolves it from its own configuration (env
``DESTINATION_TYPE`` or ``.dlt/config.toml``, credentials under ``DESTINATION__<TYPE>__CREDENTIALS``).
It must be durable and visible to every worker, because a job can resume in another process.

One table per feed, named ``<source>_<entity>``. There is no dlt incremental state: the caller's
cursor is the only cursor. Every call uses its own temporary dlt working directory.
"""

from __future__ import annotations

import logging
import os
import sys
import tempfile
import threading
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Protocol

import structlog

from cem.ingestion.errors import LoaderConfigError
from cem.ingestion.extract import http
from cem.ingestion.extract.feeds import REJECT_COLUMN, SEQ_COLUMN, FeedConfig
from cem.ingestion.extract.salesforce import (
    salesforce_accounts,
    salesforce_opportunities,
    salesforce_opportunity_lines,
    salesforce_products,
)
from cem.ingestion.extract.servicenow import (
    servicenow_alerts,
    servicenow_mss_cases,
    servicenow_security_incidents,
    servicenow_tickets,
)
from cem.ingestion.extract.stop import ExtractStopped, accepts_stop, check_stop
from cem.ingestion.extract.transform import to_row

if TYPE_CHECKING:
    import dlt

log = structlog.get_logger(__name__)

DATASET = "dlt_raw"
SCHEMA_CONTRACT: Any = {"tables": "evolve", "columns": "freeze", "data_type": "freeze"}
RETENTION = timedelta(days=7)
#: HTTP statuses that may pass on their own; every other 3xx/4xx from a source is permanent.
_RETRYABLE_STATUSES = frozenset({408, 425, 429})

RecordSource = Callable[[FeedConfig, datetime | None], Iterable[dict[str, Any]]]

_SOURCES: dict[tuple[str, str], RecordSource] = {}


def register_record_source(source_system: str, entity: str, factory: RecordSource) -> None:
    """Make ``factory`` the record source of the feed ``source_system``/``entity``.

    ``factory(cfg, since)`` validates its settings when called and returns the iterable of raw
    records (CEM-named dicts). Call it from a module named in ``CEM_INGEST_SOURCE_MODULES`` (or from
    anywhere that runs before the first extract). A second registration of the same feed raises.
    """
    key = (source_system, entity)
    if key in _SOURCES:
        existing, new = _SOURCES[key], factory
        raise ValueError(
            f"record source already registered for {source_system}/{entity}: existing "
            f"{existing.__module__}.{existing.__qualname__}, new {new.__module__}.{new.__qualname__}"
        )
    _SOURCES[key] = factory


def snapshot_record_sources() -> set[tuple[str, str]]:
    """The feeds that have a record source now (see :func:`forget_failed_record_sources`)."""
    return set(_SOURCES)


def forget_failed_record_sources(before: set[tuple[str, str]]) -> None:
    """Drop the record sources a failed import registered: only entries new since ``before`` whose
    factory's module is gone from ``sys.modules``. A submodule that imported fine stays imported and
    is not executed again, so it keeps its registration (like its loaders)."""
    for key in set(_SOURCES) - before:
        if _SOURCES[key].__module__ not in sys.modules:
            del _SOURCES[key]


def get_record_source(source_system: str, entity: str) -> RecordSource | None:
    """The registered record source of a feed, or None."""
    return _SOURCES.get((source_system, entity))


register_record_source("salesforce", "account", salesforce_accounts)
register_record_source("salesforce", "opportunity", salesforce_opportunities)
register_record_source("salesforce", "opportunity_line", salesforce_opportunity_lines)
register_record_source("salesforce", "product", salesforce_products)
register_record_source("servicenow", "ticket", servicenow_tickets)
register_record_source("servicenow", "alert", servicenow_alerts)
register_record_source("servicenow", "security_incident", servicenow_security_incidents)
register_record_source("servicenow", "mss_case", servicenow_mss_cases)


class StagingConfigError(LoaderConfigError):
    """The feed definition or the dlt configuration is missing or unusable."""


class StagingError(RuntimeError):
    """A dlt step failed. The message names the step and error class, never a value."""

    safe_to_store = True
    retryable = True


def _quiet_dlt_telemetry() -> None:
    """Call before any dlt configuration access: the first one starts dlt's runtime, telemetry
    included, so ``dlt.config`` is too late. An explicit environment setting wins."""
    os.environ.setdefault("RUNTIME__DLTHUB_TELEMETRY", "false")


def _route_dlt_logs() -> None:
    """dlt installs its own plain-text stderr handler and stops propagation; send its records to
    the application's handlers, which format and scrub them."""
    logger = logging.getLogger("dlt")
    logger.handlers.clear()
    logger.propagate = True
    logger.setLevel(logging.WARNING)


@dataclass(frozen=True)
class Extracted:
    load_id: str | None  # None iff rows == 0
    rows: int


class Staging(Protocol):
    def extract(
        self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
    ) -> Extracted:
        """Stage the feed. ``stop``, once set, aborts the extract with ``ExtractStopped``: a load
        that was cut short is never returned as complete."""
        ...

    def read(
        self, cfg: FeedConfig, load_id: str, after_seq: int | None, limit: int
    ) -> list[dict[str, Any]]:
        """Rows of one load in the order the source yielded them (``SEQ_COLUMN`` ascending, after
        ``after_seq``): every ``cfg.allow`` field, ``REJECT_COLUMN`` and ``SEQ_COLUMN``."""
        ...


def table_name(cfg: FeedConfig) -> str:
    return f"{cfg.source}_{cfg.entity}"


def source_records(
    cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
) -> Iterable[dict[str, Any]]:
    """The raw records of a feed. Source settings are validated here, before dlt runs. A record
    source that declares a ``stop`` keyword is given the stop flag to check between pages; any
    other is still stopped between records by the staging loop."""
    factory = get_record_source(cfg.source, cfg.entity)
    if factory is None:
        raise StagingConfigError(f"no record source is registered for {cfg.source}/{cfg.entity}")
    if stop is not None and accepts_stop(factory):
        return factory(cfg, since, stop=stop)  # type: ignore[call-arg]
    return factory(cfg, since)


def _failure(exc: Exception) -> Exception:
    """The error to raise for a failed dlt call: our own source errors as they are (dlt wraps
    them), a configuration error as non-retryable, anything else with a value-free message."""
    from dlt.common.configuration.exceptions import ConfigurationException
    from dlt.common.schema.exceptions import DataValidationError
    from dlt.pipeline.exceptions import PipelineConfigMissing, PipelineStepFailed

    chain: list[BaseException] = []
    link: BaseException | None = exc
    while link is not None and link not in chain:
        chain.append(link)
        link = link.__cause__ or link.__context__
    for item in chain:
        ours = (
            LoaderConfigError,
            http.SourceDataError,
            http.PagingLoop,
            http.UnexpectedNextUrl,
            ExtractStopped,
        )
        if isinstance(item, ours):
            return item
    for item in chain:
        if isinstance(item, ConfigurationException | PipelineConfigMissing):
            return StagingConfigError(
                "dlt configuration is missing or invalid (destination, source settings or "
                f"credentials): {type(item).__name__}"
            )
    for item in chain:
        # the stored schema's columns are frozen: a field added to the feed cannot be loaded
        if isinstance(item, DataValidationError) and item.schema_entity == "columns":
            return StagingConfigError(
                "the feed has columns the stored staging schema lacks: the staging schema must be "
                "migrated (see docs/ingestion-dlt.md)"
            )
    step = f" in step {exc.step}" if isinstance(exc, PipelineStepFailed) else ""
    status = getattr(getattr(chain[-1], "response", None), "status_code", None)
    http_status = f" (HTTP {status})" if isinstance(status, int) else ""
    error = StagingError(f"dlt staging failed{step}: {type(chain[-1]).__name__}{http_status}")
    if isinstance(status, int) and 300 <= status < 500 and status not in _RETRYABLE_STATUSES:
        error.retryable = False
    return error


class DltStaging(Staging):
    """`records` and `destination` are test seams; both default to the configured ones."""

    def __init__(self, records: RecordSource = source_records, destination: Any = None) -> None:
        self._records = records
        self._destination = destination

    def _pipeline(self, cfg: FeedConfig, pipelines_dir: str) -> dlt.Pipeline:
        _quiet_dlt_telemetry()
        import dlt

        # Completed load files hold allow-listed data; do not keep them on disk.
        dlt.config["load.delete_completed_jobs"] = True
        # A load that lost a job is not a snapshot: never report it as loaded.
        dlt.config["load.raise_on_failed_jobs"] = True
        pipeline = dlt.pipeline(
            pipeline_name=f"cem_{table_name(cfg)}",
            destination=self._destination,
            dataset_name=DATASET,
            pipelines_dir=pipelines_dir,
        )
        _route_dlt_logs()
        return pipeline

    def _call_records(
        self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None
    ) -> Iterable[dict[str, Any]]:
        if stop is not None and accepts_stop(self._records):
            return self._records(cfg, since, stop=stop)  # type: ignore[call-arg]
        return self._records(cfg, since)

    def _check_feed(self, cfg: FeedConfig) -> None:
        if get_record_source(cfg.source, cfg.entity) is None:
            raise StagingConfigError(
                f"no record source is registered for feed {cfg.source}/{cfg.entity} "
                "(see register_record_source in cem.ingestion.extract)"
            )
        untyped = sorted(set(cfg.allow) - set(cfg.column_types))
        if untyped:
            raise StagingConfigError(
                f"feed {cfg.source}/{cfg.entity} has no column type for: {', '.join(untyped)}"
            )

    def extract(
        self, cfg: FeedConfig, since: datetime | None, stop: threading.Event | None = None
    ) -> Extracted:
        _quiet_dlt_telemetry()  # the source's settings lookups are the first dlt access
        import dlt

        self._check_feed(cfg)
        # source settings are validated by this call, before dlt runs
        try:
            records = self._call_records(cfg, since, stop)
        except Exception as exc:
            raise _failure(exc) from None
        rows = 0
        consumed = False

        def number(row: dict[str, Any]) -> dict[str, Any]:
            nonlocal rows
            rows += 1
            return {**row, SEQ_COLUMN: rows}

        # Contract and nesting are set on the *source*: on a resource, a contract makes dlt
        # ignore max_table_nesting (child tables appear), verified on 1.33.0.
        @dlt.source(name=table_name(cfg), max_table_nesting=0, schema_contract=SCHEMA_CONTRACT)
        def source() -> Any:
            def generate() -> Any:
                nonlocal consumed
                consumed = True
                for record in records:
                    check_stop(stop)  # a source that ignores the flag is stopped per record
                    yield record
                check_stop(stop)  # the last page's end is not a complete load once stopped

            # A hint for every column so the first load creates all of them, even ones that are
            # null in it; the freeze would otherwise reject their first non-null value later.
            types = {**{f: cfg.column_types[f] for f in cfg.allow}, REJECT_COLUMN: "text"}
            columns: Any = {f: {"data_type": t, "nullable": True} for f, t in types.items()}
            columns[SEQ_COLUMN] = {"data_type": "bigint", "nullable": True}
            resource = dlt.resource(
                generate, name=table_name(cfg), write_disposition="append", columns=columns
            )
            resource.add_map(lambda record: to_row(record, cfg))
            resource.add_map(number)
            return resource

        with tempfile.TemporaryDirectory(prefix="cem-dlt-") as work:
            try:
                pipeline = self._pipeline(cfg, work)
                info = pipeline.run(source())
            except Exception as exc:
                raise _failure(exc) from None
            check_stop(stop)  # stopped during the load step: not a complete load
            if not consumed:
                raise StagingError("dlt did not consume the new records; nothing was staged")
            if info.has_failed_jobs:
                raise StagingError("the dlt load has failed jobs; the staged load is incomplete")
            if rows and len(info.loads_ids) != 1:
                raise StagingError(f"expected one dlt load, got {len(info.loads_ids)}")
            result = Extracted(info.loads_ids[0] if rows else None, rows)
            self._purge(pipeline, cfg)
            if rows:  # no rows, possibly no table
                self._index(pipeline, cfg)
        return result

    def _purge(self, pipeline: dlt.Pipeline, cfg: FeedConfig) -> None:
        """Best-effort delete of this feed's loads older than the retention period."""
        # Load ids are decimal epoch seconds stored as text; with equal integer widths (until
        # year 2286) text order is time order, so no destination-specific cast is needed.
        cutoff = f"{(datetime.now(UTC) - RETENTION).timestamp():.6f}"
        try:
            with pipeline.sql_client() as client:
                table = client.make_qualified_table_name(table_name(cfg))
                column = client.escape_column_name("_dlt_load_id")
                # identifiers come from dlt, the literal is a number formatted above
                client.execute_sql(f"DELETE FROM {table} WHERE {column} < '{cutoff}'")  # noqa: S608
        except Exception as exc:
            log.warning("staging_purge_failed", table=table_name(cfg), error=type(exc).__name__)

    def _index(self, pipeline: dlt.Pipeline, cfg: FeedConfig) -> None:
        """Best-effort, idempotent index for the page reads; a destination without indexes (or
        without this syntax) is logged and left as it is."""
        try:
            with pipeline.sql_client() as client:
                table = client.make_qualified_table_name(table_name(cfg))
                index = client.escape_column_name(f"{table_name(cfg)}_load_seq")
                columns = ", ".join(map(client.escape_column_name, ("_dlt_load_id", SEQ_COLUMN)))
                # identifiers come from dlt and the feed definition
                try:
                    client.execute_sql(f"CREATE INDEX IF NOT EXISTS {index} ON {table} ({columns})")
                except Exception as exc:
                    # SQLite qualifies the index name with the schema, not the table name
                    schema, _, bare = table.rpartition(".")
                    try:
                        client.execute_sql(
                            f"CREATE INDEX IF NOT EXISTS {schema}.{index} ON {bare} ({columns})"
                        )
                    except Exception:
                        raise exc from None
        except Exception as exc:
            log.warning("staging_index_failed", table=table_name(cfg), error=type(exc).__name__)

    def read(
        self, cfg: FeedConfig, load_id: str, after_seq: int | None, limit: int
    ) -> list[dict[str, Any]]:
        from dlt.common.destination.exceptions import DestinationUndefinedEntity

        _quiet_dlt_telemetry()
        columns = [*cfg.allow, REJECT_COLUMN, SEQ_COLUMN]
        table = table_name(cfg)
        with tempfile.TemporaryDirectory(prefix="cem-dlt-") as work:
            try:
                # a schema *name* makes dlt load that schema from the destination
                dataset = self._pipeline(cfg, work).dataset(schema=table)
                if table not in dataset.schema.tables:
                    return []
                query = dataset.table(table).select(*columns, "_dlt_load_id")
                query = query.where("_dlt_load_id", "eq", load_id)
                if after_seq is not None:
                    query = query.where(SEQ_COLUMN, "gt", after_seq)
                rows = query.order_by(SEQ_COLUMN).limit(limit).fetchall()
            except DestinationUndefinedEntity:
                return []
            except Exception as exc:
                raise _failure(exc) from None
        return [dict(zip(columns, row, strict=False)) for row in rows]
