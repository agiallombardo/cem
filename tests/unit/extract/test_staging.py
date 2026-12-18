"""Staging. The round trips need a real dlt destination and skip unless one is configured
(``DESTINATION_TYPE`` plus its credentials); they write feeds named ``roundtrip_*`` to ``dlt_raw``."""

import gzip
import json
import logging
import os
import sqlite3
import subprocess
import sys
import uuid
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import dlt
import pytest
import requests
from dlt.common.configuration.exceptions import ConfigurationException
from structlog.testing import capture_logs

from cem.ingestion.extract import (
    REJECT_COLUMN,
    SALESFORCE_ACCOUNT,
    SEQ_COLUMN,
    DltStaging,
    Extracted,
    http,
)
from cem.ingestion.extract.staging import _SOURCES, StagingConfigError, StagingError
from cem.ingestion.runner import _is_retryable

needs_destination = pytest.mark.skipif(
    not os.environ.get("DESTINATION_TYPE"), reason="no dlt destination configured"
)


def account(i, **kw):
    return {
        "source_key": f"0010000000000{i:02d}",
        "source_name": f"n{i}",
        "source_parent_key": None,
        "source_updated_at": "2026-12-01T10:00:00.000+0000",
        **kw,
    }


def records_of(*rows):
    return lambda cfg, since: iter(rows)


def test_importing_the_package_and_loading_sources_does_not_import_dlt():
    code = (
        "import sys, cem.ingestion.extract; "
        "from cem.ingestion.registry import load_sources; load_sources(); "
        "assert 'dlt' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", code], check=True)  # noqa: S603


def test_missing_destination_is_a_non_retryable_configuration_error(monkeypatch):
    monkeypatch.delenv("DESTINATION_TYPE", raising=False)
    staging = DltStaging(records=records_of(account(1)))
    for call in (
        lambda: staging.extract(SALESFORCE_ACCOUNT, None),
        lambda: staging.read(SALESFORCE_ACCOUNT, "1.0", None, 10),
    ):
        with pytest.raises(StagingConfigError) as e:
            call()
        assert e.value.retryable is False and e.value.safe_to_store is True


def test_source_configuration_error_is_raised_before_dlt_runs(monkeypatch):
    monkeypatch.setattr(http, "_lookup", lambda kind, key: None)
    with pytest.raises(http.MissingCredentials, match="base_url"):
        DltStaging().extract(SALESFORCE_ACCOUNT, None)


@pytest.mark.parametrize(
    "error, expected",
    [
        (http.SourceConfigError("sources.x.page_size is wrong"), http.SourceConfigError),
        (http.PagingLoop("page cap reached"), http.PagingLoop),
        (http.SourceDataError("bad rows"), http.SourceDataError),
        (RuntimeError("row value secret-value"), StagingError),
    ],
)
def test_errors_inside_a_dlt_run_are_unwrapped_or_value_free(
    monkeypatch, tmp_path, error, expected
):
    # any destination gets as far as extract, where the source iterator raises
    monkeypatch.setenv("DESTINATION_TYPE", "dummy")

    def failing(cfg, since):
        yield account(1)
        raise error

    with pytest.raises(expected) as e:
        DltStaging(records=failing).extract(SALESFORCE_ACCOUNT, None)
    assert "secret" not in str(e.value)
    assert e.value.__cause__ is None and e.value.__suppress_context__


def _no_records(cfg, since):
    raise AssertionError("the source must not be called")


@pytest.mark.parametrize(
    "cfg, named",
    [
        (replace(SALESFORCE_ACCOUNT, entity="contact"), "salesforce/contact"),
        (replace(SALESFORCE_ACCOUNT, column_types={"source_key": "text"}), "source_name"),
    ],
)
def test_unusable_feed_is_a_configuration_error_naming_it(cfg, named):
    with pytest.raises(StagingConfigError, match=named) as e:
        DltStaging(records=_no_records).extract(cfg, None)
    assert e.value.retryable is False


@pytest.mark.parametrize(
    "error, expected",
    [
        (ConfigurationException("secret-value"), StagingConfigError),
        (RuntimeError("row value secret-value"), StagingError),
        (http.SourceDataError("bad rows"), http.SourceDataError),
    ],
)
def test_errors_from_the_record_source_call_are_wrapped(error, expected):
    def raising(cfg, since):
        raise error

    with pytest.raises(expected) as e:
        DltStaging(records=raising).extract(SALESFORCE_ACCOUNT, None)
    assert "secret" not in str(e.value) and e.value.__suppress_context__


class _Client:
    def __init__(self, fail):
        self.fail, self.sql = fail, []

    def make_qualified_table_name(self, name):
        return f'"dlt_raw"."{name}"'

    def escape_column_name(self, name):
        return f'"{name}"'

    def execute_sql(self, sql):
        if self.fail:
            raise ConnectionError("secret-value")
        self.sql.append(sql)


class _Pipeline:
    def __init__(self, fail=False):
        self.client = _Client(fail)

    @contextmanager
    def sql_client(self):
        yield self.client


def test_purge_deletes_loads_older_than_seven_days():
    pipeline = _Pipeline()
    DltStaging()._purge(pipeline, SALESFORCE_ACCOUNT)
    [sql] = pipeline.client.sql
    head, cutoff = sql.split(" < ")
    assert head == 'DELETE FROM "dlt_raw"."salesforce_account" WHERE "_dlt_load_id"'
    age = datetime.now(UTC).timestamp() - float(cutoff.strip("'"))
    assert abs(age - timedelta(days=7).total_seconds()) < 60


def test_purge_failure_is_logged_not_raised():
    with capture_logs() as logs:
        DltStaging()._purge(_Pipeline(fail=True), SALESFORCE_ACCOUNT)
    assert [(e["event"], e["error"]) for e in logs] == [("staging_purge_failed", "ConnectionError")]
    assert "secret" not in str(logs)


def test_staged_rows_are_numbered_in_the_order_the_source_yields_them(monkeypatch, tmp_path):
    # the filesystem destination needs no driver to write; its jsonl files are read directly
    monkeypatch.setenv("DESTINATION_TYPE", "filesystem")
    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", str(tmp_path))
    rows = [account(3), account(1), account(2, source_updated_at="bad"), account(1)]
    DltStaging(records=records_of(*rows)).extract(SALESFORCE_ACCOUNT, None)

    [path] = (tmp_path / "dlt_raw" / "salesforce_account").iterdir()
    raw = path.read_bytes()
    text = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    staged = [json.loads(line) for line in text.splitlines()]
    assert sorted((r[SEQ_COLUMN], r["source_key"][:15]) for r in staged) == [
        (i, row["source_key"]) for i, row in enumerate(rows, 1)
    ]


def test_a_load_with_failed_jobs_is_an_error(monkeypatch, tmp_path):
    monkeypatch.setenv("DESTINATION_TYPE", "filesystem")
    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", str(tmp_path))
    staging = DltStaging(records=records_of(account(1)))
    real = staging._pipeline

    def with_failed_job(cfg, work):
        pipeline = real(cfg, work)

        def run(source):
            info = type(pipeline).run(pipeline, source)
            return SimpleNamespace(loads_ids=info.loads_ids, has_failed_jobs=True)

        monkeypatch.setattr(pipeline, "run", run)
        return pipeline

    monkeypatch.setattr(staging, "_pipeline", with_failed_job)
    dlt.config["load.raise_on_failed_jobs"] = False
    with pytest.raises(StagingError, match="failed jobs"):
        staging.extract(SALESFORCE_ACCOUNT, None)
    assert dlt.config["load.raise_on_failed_jobs"] is True


class _Query:
    def __init__(self):
        self.calls = []

    def __getattr__(self, name):
        def call(*args):
            self.calls.append((name, *args))
            return [] if name == "fetchall" else self

        return call


def test_read_orders_and_pages_on_the_row_sequence(monkeypatch):
    query = _Query()
    schema = SimpleNamespace(tables={"salesforce_account"})
    dataset = SimpleNamespace(schema=schema, table=lambda name: query)
    pipeline = SimpleNamespace(dataset=lambda schema: dataset)
    staging = DltStaging()
    monkeypatch.setattr(staging, "_pipeline", lambda cfg, work: pipeline)

    assert staging.read(SALESFORCE_ACCOUNT, "1.0", 9, 3) == []
    assert query.calls == [
        ("select", *SALESFORCE_ACCOUNT.allow, REJECT_COLUMN, SEQ_COLUMN, "_dlt_load_id"),
        ("where", "_dlt_load_id", "eq", "1.0"),
        ("where", SEQ_COLUMN, "gt", 9),
        ("order_by", SEQ_COLUMN),
        ("limit", 3),
        ("fetchall",),
    ]


@pytest.fixture
def feed(monkeypatch):
    cfg = replace(SALESFORCE_ACCOUNT, source=f"roundtrip_{uuid.uuid4().hex[:8]}")
    monkeypatch.setitem(_SOURCES, (cfg.source, cfg.entity), records_of())
    return cfg


@needs_destination
def test_round_trip_from_a_second_instance_in_an_empty_directory(feed, monkeypatch, tmp_path):
    rows = [account(i) for i in range(1, 6)] + [account(6, source_updated_at="bad")]
    first = DltStaging(records=records_of(*rows)).extract(feed, None)
    assert first.rows == 6 and first.load_id
    # a later extract must not leak into the first load
    DltStaging(records=records_of(account(7))).extract(feed, None)

    monkeypatch.chdir(tmp_path)
    reader = DltStaging()
    got, after = [], None
    while page := reader.read(feed, first.load_id, after, 4):
        got += page
        after = page[-1][SEQ_COLUMN]
    assert [r[SEQ_COLUMN] for r in got] == [1, 2, 3, 4, 5, 6]
    assert [r["source_name"] for r in got] == ["n1", "n2", "n3", "n4", "n5", None]
    assert all(set(r) == {*feed.allow, REJECT_COLUMN, SEQ_COLUMN} for r in got)
    assert sum(r[REJECT_COLUMN] is not None for r in got) == 1
    assert reader.read(feed, "1.0", None, 10) == []


@needs_destination
def test_round_trip_all_rejected_first_load_then_good_rows(feed):
    """Every column is created up front, so the column freeze accepts later values."""
    DltStaging(records=records_of(account(1, source_key="bad"))).extract(feed, None)
    later = DltStaging(records=records_of(account(2, source_parent_key="001000000000001"))).extract(
        feed, None
    )
    [row] = DltStaging().read(feed, later.load_id, None, 10)
    assert row["source_parent_key"] == "001000000000001AAA" and row[REJECT_COLUMN] is None


@needs_destination
def test_round_trip_reads_in_source_order_with_a_repeated_key(feed):
    """Keys out of order, one yielded twice: pages of 2 come back exactly as the source gave them."""
    order = [7, 2, 9, 1, 2, 5, 8, 3, 4, 6, 12, 11]
    rows = [account(k, source_name=f"v{i}") for i, k in enumerate(order)]
    loaded = DltStaging(records=records_of(*rows)).extract(feed, None)

    got, after = [], None
    while page := DltStaging().read(feed, loaded.load_id, after, 2):
        got += page
        after = page[-1][SEQ_COLUMN]
    assert [r["source_name"] for r in got] == [f"v{i}" for i in range(len(order))]
    assert [r[SEQ_COLUMN] for r in got] == list(range(1, len(order) + 1))


@needs_destination
def test_round_trip_empty_extract(feed):
    assert DltStaging(records=records_of()).extract(feed, None) == Extracted(None, 0)
    assert DltStaging().read(feed, "1.0", None, 10) == []


class _SourceHTTPError(Exception):
    def __init__(self, status):
        super().__init__("secret-value")
        self.response = SimpleNamespace(status_code=status)


@pytest.mark.parametrize(
    "status, retryable",
    [
        (301, False),
        (400, False),
        (401, False),
        (403, False),
        (404, False),
        (408, True),
        (425, True),
        (429, True),
        (500, True),
        (503, True),
    ],
)
def test_http_status_decides_whether_a_staging_error_is_retried(status, retryable):
    def raising(cfg, since):
        raise _SourceHTTPError(status)

    with pytest.raises(StagingError, match=f"HTTP {status}") as e:
        DltStaging(records=raising).extract(SALESFORCE_ACCOUNT, None)
    assert _is_retryable(e.value) is retryable and "secret" not in str(e.value)


def test_a_401_inside_a_dlt_run_is_not_retried(monkeypatch):
    monkeypatch.setenv("DESTINATION_TYPE", "dummy")

    def failing(cfg, since):
        yield account(1)
        response = requests.Response()
        response.status_code, response.url = 401, "https://acme.example.invalid/x"
        response.raise_for_status()

    with pytest.raises(StagingError, match="HTTP 401") as e:
        DltStaging(records=failing).extract(SALESFORCE_ACCOUNT, None)
    assert _is_retryable(e.value) is False


def test_dlt_logs_go_through_the_application_handlers(monkeypatch, tmp_path):
    monkeypatch.setenv("DESTINATION_TYPE", "filesystem")
    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", str(tmp_path))
    DltStaging(records=records_of(account(1))).extract(SALESFORCE_ACCOUNT, None)
    logger = logging.getLogger("dlt")
    assert logger.handlers == [] and logger.propagate and logger.level == logging.WARNING


def test_telemetry_does_not_start_without_any_telemetry_setting(tmp_path):
    code = (
        "from cem.ingestion.extract import SALESFORCE_ACCOUNT as cfg, DltStaging\n"
        "from cem.ingestion.extract.staging import StagingError\n"
        "from dlt.common.runtime import anon_tracker, telemetry\n"
        "started = []\n"
        "anon_tracker.init_anon_tracker = telemetry.init_anon_tracker = "
        "lambda c: started.append(c)\n"
        # the real source looks its settings up (a dlt access) before any pipeline exists
        "try:\n"
        "    DltStaging().extract(cfg, None)\n"
        "except Exception:\n"
        "    pass\n"
        "row = {'source_key': '001000000000001', 'source_name': 'n'}\n"
        "DltStaging(records=lambda c, s: iter([row])).extract(cfg, None)\n"
        "assert not started, 'telemetry started'\n"
    )
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RUNTIME__", "SOURCES__"))}
    env |= {
        "HOME": str(tmp_path),
        "DLT_DATA_DIR": str(tmp_path / "data"),
        "HTTPS_PROXY": "http://127.0.0.1:9",  # nothing may leave, whatever the outcome
        "DESTINATION_TYPE": "filesystem",
        "DESTINATION__FILESYSTEM__BUCKET_URL": str(tmp_path / "out"),
    }
    subprocess.run([sys.executable, "-c", code], check=True, cwd=tmp_path, env=env)  # noqa: S603


def test_a_field_added_to_the_allow_list_is_a_configuration_error(monkeypatch, tmp_path):
    monkeypatch.setenv("DESTINATION_TYPE", "filesystem")
    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", str(tmp_path))
    DltStaging(records=records_of(account(1))).extract(SALESFORCE_ACCOUNT, None)
    wider = replace(
        SALESFORCE_ACCOUNT,
        allow=(*SALESFORCE_ACCOUNT.allow, "source_tier"),
        column_types={**SALESFORCE_ACCOUNT.column_types, "source_tier": "text"},
    )
    staging = DltStaging(records=records_of(account(2, source_tier="secret-value")))
    with pytest.raises(StagingConfigError, match="staging schema must be migrated") as e:
        staging.extract(wider, None)
    assert _is_retryable(e.value) is False and "secret" not in str(e.value)


def test_index_is_created_if_missing_on_the_load_and_sequence_columns():
    pipeline = _Pipeline()
    DltStaging()._index(pipeline, SALESFORCE_ACCOUNT)
    assert pipeline.client.sql == [
        'CREATE INDEX IF NOT EXISTS "salesforce_account_load_seq" ON '
        '"dlt_raw"."salesforce_account" ("_dlt_load_id", "row_seq")'
    ]


def test_index_failure_is_logged_not_raised():
    with capture_logs() as logs:
        DltStaging()._index(_Pipeline(fail=True), SALESFORCE_ACCOUNT)
    assert [(e["event"], e["error"]) for e in logs] == [("staging_index_failed", "ConnectionError")]
    assert "secret" not in str(logs)


def test_extract_leaves_one_index_on_a_sql_destination(monkeypatch, tmp_path):
    monkeypatch.setenv("DESTINATION_TYPE", "sqlalchemy")
    monkeypatch.setenv(
        "DESTINATION__SQLALCHEMY__CREDENTIALS", f"sqlite:///{tmp_path / 'staging.db'}"
    )
    for i in (1, 2):
        DltStaging(records=records_of(account(i))).extract(SALESFORCE_ACCOUNT, None)
    found = []
    for path in tmp_path.iterdir():
        with sqlite3.connect(path) as db:
            found += db.execute(
                "SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE '%load_seq'"
            ).fetchall()
    assert found == [("salesforce_account_load_seq",)]


# ---- record sources outside the package -------------------------------------------------------


@pytest.fixture
def clean_sources(monkeypatch):
    from cem.ingestion.extract import staging

    monkeypatch.setattr(staging, "_SOURCES", dict(staging._SOURCES))


def test_the_shipped_sources_are_registered_through_the_public_call():
    from cem.ingestion.extract import get_record_source
    from cem.ingestion.extract.salesforce import salesforce_accounts
    from cem.ingestion.extract.servicenow import servicenow_tickets

    assert get_record_source("salesforce", "account") is salesforce_accounts
    assert get_record_source("servicenow", "ticket") is servicenow_tickets
    assert get_record_source("acme", "widget") is None


def test_an_out_of_package_source_registers_and_passes_the_feed_check(clean_sources):
    from cem.ingestion.extract import get_record_source, register_record_source

    cfg = replace(SALESFORCE_ACCOUNT, source="acme", entity="widget")
    with pytest.raises(StagingConfigError, match="acme/widget"):
        DltStaging()._check_feed(cfg)
    register_record_source("acme", "widget", records_of())
    assert get_record_source("acme", "widget") is not None
    DltStaging(records=records_of())._check_feed(cfg)  # no error


def test_an_unregistered_source_is_a_clear_non_retryable_error(clean_sources):
    cfg = replace(SALESFORCE_ACCOUNT, source="acme", entity="widget")
    with pytest.raises(
        StagingConfigError, match=r"no record source is registered.*acme/widget"
    ) as e:
        DltStaging(records=_no_records).extract(cfg, None)
    assert e.value.retryable is False


def test_the_column_type_check_still_applies_to_a_registered_source(clean_sources):
    from cem.ingestion.extract import register_record_source

    register_record_source("acme", "widget", records_of())
    cfg = replace(
        SALESFORCE_ACCOUNT, source="acme", entity="widget", column_types={"source_key": "text"}
    )
    with pytest.raises(StagingConfigError, match="source_name"):
        DltStaging()._check_feed(cfg)


def test_registering_a_feed_twice_names_both_registrants(clean_sources):
    from cem.ingestion.extract import register_record_source

    def first(cfg, since):
        return iter(())

    def second(cfg, since):
        return iter(())

    register_record_source("acme", "widget", first)
    with pytest.raises(ValueError, match=r"first.*second"):
        register_record_source("acme", "widget", second)


# ---- stopping an extract ------------------------------------------------------------------------


def _filesystem(monkeypatch, tmp_path):
    monkeypatch.setenv("DESTINATION_TYPE", "filesystem")
    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", str(tmp_path))


def test_a_source_that_ignores_the_flag_is_stopped_per_record_and_nothing_is_staged(
    monkeypatch, tmp_path
):
    import threading

    from cem.ingestion.extract.stop import ExtractStopped

    _filesystem(monkeypatch, tmp_path)
    stop = threading.Event()
    pulled = []

    def slow(cfg, since):  # no ``stop`` parameter
        for i in range(1, 100):
            pulled.append(i)
            if i == 3:
                stop.set()  # the awaiting task was cancelled during the third record
            yield account(i)

    with pytest.raises(ExtractStopped) as e:
        DltStaging(records=slow).extract(SALESFORCE_ACCOUNT, None, stop)
    assert e.value.retryable is True and e.value.safe_to_store is True
    assert len(pulled) <= 4  # at most the record in flight when the flag was set
    assert not (tmp_path / "dlt_raw" / "salesforce_account").exists()  # no load: not readable


def test_a_source_that_takes_the_flag_is_given_it_and_stops_between_pages(monkeypatch, tmp_path):
    import threading

    from cem.ingestion.extract.stop import ExtractStopped, check_stop

    _filesystem(monkeypatch, tmp_path)
    stop = threading.Event()
    pages = []

    def paged(cfg, since, stop=None):
        for page in range(1, 50):
            check_stop(stop)
            pages.append(page)
            if page == 2:
                stop.set()
            yield account(page)

    with pytest.raises(ExtractStopped):
        DltStaging(records=paged).extract(SALESFORCE_ACCOUNT, None, stop)
    assert pages == [1, 2]


def test_a_stop_set_while_loading_is_not_a_complete_load(monkeypatch, tmp_path):
    import threading

    from cem.ingestion.extract.stop import ExtractStopped

    _filesystem(monkeypatch, tmp_path)
    stop = threading.Event()
    staging = DltStaging(records=records_of(account(1)))
    real = staging._pipeline

    def stopping_pipeline(cfg, work):
        pipeline = real(cfg, work)
        run = pipeline.run

        def run_then_stop(source):
            info = run(source)
            stop.set()  # cancelled during the load step
            return info

        monkeypatch.setattr(pipeline, "run", run_then_stop)
        return pipeline

    monkeypatch.setattr(staging, "_pipeline", stopping_pipeline)
    result = None
    with pytest.raises(ExtractStopped):
        result = staging.extract(SALESFORCE_ACCOUNT, None, stop)
    # no Extracted (load id, row count) came back, so no page token can ever name this load; the
    # files dlt wrote are an orphan that nothing reads
    assert result is None


def test_an_unstopped_extract_is_unchanged(monkeypatch, tmp_path):
    import threading

    _filesystem(monkeypatch, tmp_path)
    stop = threading.Event()
    got = DltStaging(records=records_of(account(1), account(2))).extract(
        SALESFORCE_ACCOUNT, None, stop
    )
    assert got.rows == 2 and got.load_id is not None
    assert not stop.is_set()  # extract never sets the flag itself


@pytest.mark.parametrize(
    "module, fn", [("salesforce", "salesforce_accounts"), ("servicenow", "servicenow_tickets")]
)
def test_the_shipped_sources_check_the_flag_before_the_first_request(monkeypatch, module, fn):
    import importlib
    import threading

    from cem.ingestion.extract import SERVICENOW_TICKET
    from cem.ingestion.extract.stop import ExtractStopped

    class NoRequests(requests.Session):
        def request(self, *args, **kwargs):
            raise AssertionError("a request was made after the stop")

    values = {"base_url": "https://x.example.com", "access_token": "t"}
    monkeypatch.setattr(
        http,
        "_lookup",
        lambda kind, key: (
            values.get(key.split(".")[-1]) if key.startswith(f"sources.{module}.") else None
        ),
    )
    cfg = SALESFORCE_ACCOUNT if module == "salesforce" else SERVICENOW_TICKET
    stop = threading.Event()
    stop.set()
    source = getattr(importlib.import_module(f"cem.ingestion.extract.{module}"), fn)
    with pytest.raises(ExtractStopped):
        list(source(cfg, None, session=NoRequests(), stop=stop))


def test_only_a_parameter_named_stop_counts_as_taking_the_flag():
    from cem.ingestion.extract.stop import accepts_stop

    assert accepts_stop(lambda cfg, since, stop=None: None)
    assert accepts_stop(lambda cfg, since, *, stop: None)
    assert not accepts_stop(lambda cfg, since, **kwargs: None)
    assert not accepts_stop(lambda cfg, since: None)
    assert not accepts_stop(lambda cfg, since, stop, /: None)  # cannot be passed by keyword


def test_a_record_source_registered_by_a_module_that_then_raised_is_forgotten(
    clean_sources, tmp_path, monkeypatch
):
    import sys

    from cem.ingestion import registry
    from cem.ingestion.extract import get_record_source

    (tmp_path / "acme_halfway.py").write_text(
        "from cem.ingestion.extract import register_record_source\n"
        "register_record_source('acme', 'halfway', lambda cfg, since: iter(()))\n"
        "raise RuntimeError('the real error')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    for _ in range(2):  # the retry meets the same error, not "already registered"
        with pytest.raises(registry.SourceModuleError, match="acme_halfway") as e:
            registry._import_extra("acme_halfway")
        assert isinstance(e.value.__cause__, RuntimeError)
        assert "the real error" not in str(e.value)  # the detail stays on the chained cause
        assert get_record_source("acme", "halfway") is None
    sys.modules.pop("acme_halfway", None)


def test_a_failed_package_import_keeps_the_record_sources_of_submodules_that_imported(
    clean_sources, tmp_path, monkeypatch
):
    import sys

    from cem.ingestion import registry
    from cem.ingestion.extract import get_record_source

    pkg = tmp_path / "acme_pkg2"
    pkg.mkdir()
    (pkg / "__init__.py").write_text("")
    (pkg / "a.py").write_text(
        "from cem.ingestion.extract import register_record_source\n"
        "register_record_source('acme', 'a', lambda cfg, since: iter(()))\n"
    )
    (pkg / "b.py").write_text(
        "from cem.ingestion.extract import register_record_source\n"
        "register_record_source('acme', 'b', lambda cfg, since: iter(()))\n"
        "raise RuntimeError('the real error')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    try:
        for _ in range(2):  # the retry meets b's error again, never "already registered"
            with pytest.raises(registry.SourceModuleError) as e:
                registry._import_extra("acme_pkg2")
            assert isinstance(e.value.__cause__, RuntimeError)
            assert get_record_source("acme", "a") is not None  # a stays imported: kept
            assert get_record_source("acme", "b") is None  # b is gone from sys.modules: dropped
    finally:
        for name in [m for m in sys.modules if m.startswith("acme_pkg2")]:
            del sys.modules[name]
