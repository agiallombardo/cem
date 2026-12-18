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
