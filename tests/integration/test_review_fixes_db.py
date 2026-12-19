"""Migration 0002 (review fixes): scoped rebuild claim, audit rows without staff PII, finished ingest jobs keep
their attempt record, v_feed_run_daily counts stopped batches, key_format replaces the 'salesforce' code test."""

from __future__ import annotations

import re
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from alembic import command

from tests.integration.conftest import alembic_config, load_example_seeds, throwaway_database
from tests.integration.rev10_catalog import libpq_url

pytestmark = pytest.mark.integration

_SESSION = (
    "SELECT set_config('TimeZone', 'UTC', true), set_config('DateStyle', 'ISO, MDY', true), "
    "set_config('cem.actor', 'test', true)"
)
SCOPES = (
    "identity",
    "customer",
    "ticket_day",
    "ticket_noid_day",
    "ticket_all_day",
    "alert_day",
    "alert_noid_day",
    "alert_all_day",
    "all_sold",
)


@pytest.fixture(scope="module")
def url() -> Iterator[str]:
    """Its own database: the claim tests commit rows from two sessions."""
    with throwaway_database() as u:
        command.upgrade(alembic_config(u), "head")
        yield u


def connect(url: str, **kwargs: Any) -> psycopg.Connection[Any]:
    conn = psycopg.connect(libpq_url(url), **kwargs)
    conn.execute(_SESSION)  # type: ignore[arg-type]
    return conn


def one(conn: psycopg.Connection[Any], sql: str, *params: Any) -> Any:
    row = conn.execute(sql, params or None).fetchone()  # type: ignore[arg-type]
    assert row is not None
    return row[0]


# ---- 1. scoped rebuild claim --------------------------------------------------------------------------


def _queue(conn: psycopg.Connection[Any], scope: str, reason: str, n: int = 1) -> None:
    for _ in range(n):
        conn.execute(
            "INSERT INTO summary.rebuild_queue (scope, from_day, reason) VALUES (%s, '2026-01-01', %s)",
            (scope, reason),
        )


def test_claim_scoped_takes_only_the_named_scopes(url: str) -> None:
    with connect(url) as conn:
        conn.execute("DELETE FROM summary.rebuild_queue")  # ok: nothing else shares this database
        _queue(conn, "ticket_all_day", "t", 2)
        _queue(conn, "alert_all_day", "a")
        _queue(conn, "all_sold", "s")
        got = conn.execute(
            "SELECT scope, queued_rows FROM summary.claim_rebuild(ARRAY['ticket_all_day'])"
        ).fetchall()
        assert got == [("ticket_all_day", 2)]
        left = conn.execute(
            "SELECT scope FROM summary.rebuild_queue WHERE processed_at IS NULL ORDER BY scope"
        ).fetchall()
        assert sorted(left) == [
            ("alert_all_day",),
            ("all_sold",),
        ]  # a scope nobody named stays unprocessed
        assert (
            conn.execute("SELECT * FROM summary.claim_rebuild(ARRAY['ticket_all_day'])").fetchall()
            == []
        )
        assert conn.execute("SELECT * FROM summary.claim_rebuild(ARRAY[]::text[])").fetchall() == []
        # the zero-argument function is unchanged: it claims everything that is left
        rest = conn.execute("SELECT scope FROM summary.claim_rebuild()").fetchall()
        assert sorted(rest) == [("alert_all_day",), ("all_sold",)]
        conn.rollback()


def test_two_sessions_with_disjoint_scopes_do_not_take_each_others_rows(url: str) -> None:
    with connect(url) as setup:
        setup.execute("DELETE FROM summary.rebuild_queue")
        _queue(setup, "ticket_all_day", "t", 3)
        _queue(setup, "alert_all_day", "a", 2)
        setup.commit()
    try:
        with connect(url) as a, connect(url) as b:
            a.execute("BEGIN")
            b.execute("BEGIN")
            b.execute("SET LOCAL lock_timeout = '2s'")  # a wait would fail the test, not hang it
            got_a = a.execute(
                "SELECT scope, queued_rows FROM summary.claim_rebuild(ARRAY['ticket_all_day'])"
            ).fetchall()
            got_b = b.execute(
                "SELECT scope, queued_rows FROM summary.claim_rebuild(ARRAY['alert_all_day'])"
            ).fetchall()
            assert got_a == [("ticket_all_day", 3)]
            assert got_b == [("alert_all_day", 2)]
            # same scope while the first claim is still open: the locked rows are skipped, not waited for
            assert (
                b.execute("SELECT * FROM summary.claim_rebuild(ARRAY['ticket_all_day'])").fetchall()
                == []
            )
            a.commit()
            b.commit()
        with connect(url) as check:
            assert (
                one(check, "SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NULL")
                == 0
            )
    finally:
        with connect(url) as clean:
            clean.execute("DELETE FROM summary.rebuild_queue")
            clean.commit()


def test_claim_scoped_refuses_unknown_scopes_and_nulls(url: str) -> None:
    with connect(url) as conn:
        _queue(conn, "all_sold", "s")
        for bad in ("ARRAY['all_sold', 'nope']", "ARRAY['all_sold', NULL]", "NULL::text[]"):
            with pytest.raises(
                psycopg.errors.InvalidParameterValue, match="claim_rebuild"
            ):  # 22023
                conn.execute(f"SELECT * FROM summary.claim_rebuild({bad})")  # type: ignore[arg-type]  # noqa: S608
            conn.rollback()
            _queue(conn, "all_sold", "s")
        # a refused call claimed nothing
        assert (
            one(conn, "SELECT count(*) FROM summary.rebuild_queue WHERE processed_at IS NOT NULL")
            == 0
        )
        conn.rollback()


def test_the_scope_list_of_the_function_is_the_check_list(url: str) -> None:
    with connect(url) as conn:
        check = one(
            conn,
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid = 'summary.rebuild_queue'::regclass AND conname = 'rebuild_queue_scope_check'",
        )
        body = one(
            conn,
            "SELECT prosrc FROM pg_proc WHERE oid = 'summary.claim_rebuild(text[])'::regprocedure",
        )
    assert sorted(re.findall(r"'(\w+)'::text", check)) == sorted(SCOPES)
    assert sorted(re.findall(r"'(\w+)'", body.split("v_known")[1].split(";")[0])) == sorted(SCOPES)


def test_the_overload_keeps_the_conventions_of_the_original(url: str) -> None:
    with connect(url) as conn:
        rows = conn.execute(
            "SELECT p.provolatile, p.prosecdef, p.proconfig, pg_get_function_result(p.oid) FROM pg_proc p "
            "WHERE p.proname = 'claim_rebuild' AND p.pronamespace = 'summary'::regnamespace ORDER BY p.pronargs"
        ).fetchall()
    assert len(rows) == 2
    assert rows[0] == rows[1]
    assert rows[0][2] == ["search_path=pg_catalog, pg_temp"]


# ---- 2. audit rows without staff PII ------------------------------------------------------------------


def test_assignee_audit_rows_leave_out_email_and_display_name(url: str) -> None:
    with connect(url) as conn:
        ss = one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES ('aud_t', 'aud', 'ticketing') "
            "RETURNING source_system_id",
        )
        team = one(conn, "INSERT INTO core.team (code, name) VALUES ('t1', 't1') RETURNING team_id")
        aid = one(
            conn,
            "INSERT INTO core.assignee (source_system_id, source_key, username, display_name, email) "
            "VALUES (%s, 'u1', 'pat.staff', 'Pat Staff', 'pat@example.test') RETURNING assignee_id",
            ss,
        )
        conn.execute("UPDATE core.assignee SET team_id = %s WHERE assignee_id = %s", (team, aid))
        conn.execute("DELETE FROM core.assignee WHERE assignee_id = %s", (aid,))
        audited = conn.execute(
            "SELECT action, row_pk, before_row, after_row FROM core.audit_log "
            "WHERE table_name = 'core.assignee' ORDER BY audit_id"
        ).fetchall()
        conn.rollback()
    assert [a[0] for a in audited] == ["UPDATE", "DELETE"]
    for _action, pk, before, after in audited:
        assert pk == str(aid)
        for image in (before, after):
            if image is not None:
                assert not {"email", "display_name", "username"} & set(image)
                assert {"assignee_id", "team_id", "source_key"} <= set(image)
    assert "pat@example.test" not in str(audited) and "pat.staff" not in str(audited)


def test_assignee_insert_with_a_team_is_audited_without_pii(url: str) -> None:
    with connect(url) as conn:
        ss = one(
            conn,
            "INSERT INTO core.source_system (code, name, domain) VALUES ('aud_i', 'aud', 'ticketing') "
            "RETURNING source_system_id",
        )
        team = one(conn, "INSERT INTO core.team (code, name) VALUES ('t2', 't2') RETURNING team_id")
        conn.execute(
            "INSERT INTO core.assignee (source_system_id, source_key, username, display_name, email, team_id) "
            "VALUES (%s, 'u2', 'sam.staff', 'Sam Staff', 'sam@example.test', %s)",
            (ss, team),
        )
        after = one(conn, "SELECT after_row FROM core.audit_log WHERE table_name = 'core.assignee'")
        conn.rollback()
    assert not {"email", "display_name", "username"} & set(after) and after["team_id"] == team


def test_load_example_seeds_leaves_the_callers_transaction_open(url: str) -> None:
    with connect(url) as conn:
        load_example_seeds(conn)
        assert conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
        assert (
            one(conn, "SHOW TimeZone") == "UTC"
        )  # the transaction-local settings were not dropped
        assert one(conn, "SELECT current_setting('cem.actor')") == "test"
        assert one(conn, "SELECT count(*) FROM core.unit WHERE unit_code = 'endpoint'") == 1
        conn.rollback()
        assert (
            one(conn, "SELECT count(*) FROM core.unit WHERE unit_code = 'endpoint'") == 0
        )  # undone, not leaked


def test_another_audited_table_keeps_its_whole_row(url: str) -> None:
    with connect(url) as conn:
        load_example_seeds(conn)  # the baseline has no unit conversion; the example pack has two
        uid = one(conn, "SELECT min(unit_conversion_id) FROM core.unit_conversion")
        conn.execute(
            "UPDATE core.unit_conversion SET factor = factor WHERE unit_conversion_id = %s", (uid,)
        )
        cols = [
            r[0]
            for r in conn.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'core' AND table_name = 'unit_conversion'"
            ).fetchall()
        ]
        before, after, pk = conn.execute(
            "SELECT before_row, after_row, row_pk FROM core.audit_log "
            "WHERE table_name = 'core.unit_conversion' ORDER BY audit_id DESC LIMIT 1"
        ).fetchone()  # type: ignore[misc]
        conn.rollback()
    assert pk == str(uid)
    assert sorted(before) == sorted(cols) == sorted(after)


# ---- 3. finished ingest jobs keep their attempt record ------------------------------------------------


def _feed(conn: psycopg.Connection[Any], code: str) -> int:
    ss = one(
        conn,
        "INSERT INTO core.source_system (code, name, domain) VALUES (%s, %s, 'ticketing') "
        "RETURNING source_system_id",
        code,
        code,
    )
    conn.execute(
        "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, expected_interval, "
        "late_after) VALUES (%s, 'account', 'f', 'landing', interval '1 hour', interval '2 hours')",
        (ss,),
    )
    return int(ss)


def _job(conn: psycopg.Connection[Any], ss: int, status: str, kind: str = "manual") -> int:
    finished = "now()" if status in ("succeeded", "failed", "cancelled") else "NULL"
    lease = "'w1', now() + interval '1 hour'" if status == "running" else "NULL, NULL"
    return int(
        one(
            conn,
            "INSERT INTO landing.ingest_job (kind, source_system_id, entity, status, requested_by, "  # noqa: S608
            f"attempts, last_error, finished_at, lease_owner, lease_until) VALUES (%s, %s, 'account', %s, 't', 2, "
            f"'boom', {finished}, {lease}) RETURNING job_id",
            kind,
            ss,
            status,
        )
    )


@pytest.mark.parametrize("status", ["succeeded", "failed", "cancelled"])
@pytest.mark.parametrize(
    "column,value", [("attempts", "3"), ("last_error", "'other'"), ("last_error", "NULL")]
)
def test_a_finished_job_refuses_changes_to_its_attempt_record(
    url: str, status: str, column: str, value: str
) -> None:
    with connect(url) as conn:
        ss = _feed(conn, f"fin_{status}_{column}_{value.strip(chr(39)).lower()}")
        job = _job(conn, ss, status)
        with pytest.raises(psycopg.errors.RaiseException, match="keeps its attempt record"):
            conn.execute(  # type: ignore[call-overload]
                f"UPDATE landing.ingest_job SET {column} = {value} WHERE job_id = %s",  # noqa: S608
                (job,),
            )
        conn.rollback()


def test_a_finished_job_still_takes_every_other_stamp(url: str) -> None:
    with connect(url) as conn:
        ss = _feed(conn, "fin_other")
        job = _job(conn, ss, "succeeded", kind="shadow")
        # the shadow purge stamps; a no-op write of the record itself passes; so does another column
        conn.execute(
            "UPDATE landing.ingest_job SET shadow_purge_started_at = now() WHERE job_id = %s",
            (job,),
        )
        conn.execute(
            "UPDATE landing.ingest_job SET shadow_purged_at = now() WHERE job_id = %s", (job,)
        )
        conn.execute(
            "UPDATE landing.ingest_job SET attempts = attempts, last_error = last_error WHERE job_id = %s",
            (job,),
        )
        conn.execute(
            "UPDATE landing.ingest_job SET params = '{\"x\": 1}'::jsonb WHERE job_id = %s", (job,)
        )
        conn.rollback()


def test_a_running_job_ending_still_records_its_attempt(url: str) -> None:
    with connect(url) as conn:
        ss = _feed(conn, "fin_running")
        job = _job(conn, ss, "running")
        conn.execute(
            "UPDATE landing.ingest_job SET status = 'failed', attempts = attempts + 1, last_error = 'e', "
            "lease_owner = NULL, lease_until = NULL, finished_at = now() WHERE job_id = %s",
            (job,),
        )
        assert conn.execute(
            "SELECT attempts, last_error FROM landing.ingest_job WHERE job_id = %s", (job,)
        ).fetchone() == (3, "e")
        conn.rollback()


# ---- 4. v_feed_run_daily counts stopped batches -------------------------------------------------------


def test_feed_run_daily_counts_stopped_batches_in_a_last_column(url: str) -> None:
    with connect(url) as conn:
        ss = _feed(conn, "run_daily")
        for status in ("succeeded", "failed", "stopped", "stopped"):
            conn.execute(
                "INSERT INTO landing.load_batch (source_system_id, entity, load_kind, status, started_at, finished_at) "
                "VALUES (%s, 'account', 'delta', %s, now() - interval '2 minutes', now() - interval '1 minute')",
                (ss, status),
            )
        cur = conn.execute(
            "SELECT * FROM landing.v_feed_run_daily WHERE source_system = 'run_daily'"
        )
        cols = [d.name for d in cur.description or []]
        row = dict(zip(cols, cur.fetchone() or (), strict=True))
        conn.rollback()
    assert cols[-1] == "stopped"
    assert cols[:-1] == [
        "feed_id", "source_system", "entity", "run_date", "runs", "succeeded", "failed",
        "rows_received", "rows_changed", "rows_rejected", "avg_run_seconds", "max_run_seconds",
    ]  # fmt: skip
    assert (row["runs"], row["succeeded"], row["failed"], row["stopped"]) == (4, 1, 1, 2)


# ---- 5. key_format replaces the 'salesforce' code test --------------------------------------------------

SF15 = "001000000000001"  # 15 characters; its 18-character form is core.sf_id18(SF15)


def _identity(conn: psycopg.Connection[Any], ss: int, key: str) -> int:
    return int(
        one(
            conn,
            "INSERT INTO core.source_identity (source_system_id, entity_kind, source_key, source_name) "
            "VALUES (%s, 'account', %s, 'n') RETURNING source_identity_id",
            ss,
            key,
        )
    )


def _system(conn: psycopg.Connection[Any], code: str, key_format: str | None) -> int:
    if key_format is None:
        return int(
            one(
                conn,
                "INSERT INTO core.source_system (code, name, domain) VALUES (%s, %s, 'crm') RETURNING source_system_id",
                code,
                code,
            )
        )
    return int(
        one(
            conn,
            "INSERT INTO core.source_system (code, name, domain, key_format) VALUES (%s, %s, 'crm', %s) RETURNING source_system_id",
            code,
            code,
            key_format,
        )
    )


def _hits(conn: psycopg.Connection[Any], key: str) -> set[str]:
    return {
        r[0]
        for r in conn.execute(
            "SELECT source_key FROM core.lookup_by_any_id(%s) WHERE matched_input", (key,)
        ).fetchall()
    }


def test_key_format_is_a_validated_check_with_a_plain_default(url: str) -> None:
    with connect(url) as conn:
        col = conn.execute(
            "SELECT is_nullable, column_default, ordinal_position = (SELECT max(ordinal_position) "
            "FROM information_schema.columns WHERE table_schema = 'core' AND table_name = 'source_system') "
            "FROM information_schema.columns WHERE table_schema = 'core' AND table_name = 'source_system' "
            "AND column_name = 'key_format'"
        ).fetchone()
        assert col == ("NO", "'plain'::text", True)
        assert (
            one(
                conn,
                "SELECT convalidated FROM pg_constraint WHERE conname = 'source_system_key_format_check'",
            )
            is True
        )
        with pytest.raises(psycopg.errors.CheckViolation, match="source_system_key_format_check"):
            _system(conn, "bad_fmt", "vendor")
        conn.rollback()


def test_a_system_with_key_format_sf_id_matches_by_both_id_forms_whatever_its_code(
    url: str,
) -> None:
    with connect(url) as conn:
        sf18 = one(conn, "SELECT core.sf_id18(%s)", SF15)
        other = _system(conn, "crm_two", "sf_id")
        _identity(conn, other, sf18)
        assert _hits(conn, SF15) == {sf18}  # a 15-character id finds its 18-character twin
        assert _hits(conn, sf18.lower()) == {sf18}  # in any case
        conn.rollback()


def test_a_plain_system_called_salesforce_no_longer_gets_the_salesforce_rule(url: str) -> None:
    with connect(url) as conn:
        sf18 = one(conn, "SELECT core.sf_id18(%s)", SF15)
        sf = _system(conn, "salesforce", None)  # code alone decides nothing now
        _identity(conn, sf, sf18)
        # 'plain': matched case-insensitively on the key as stored, plus the 18-character form of the input
        assert _hits(conn, SF15) == {sf18}
        assert _hits(conn, sf18.upper()) == {sf18}
        conn.rollback()


def test_sf_id_systems_keep_two_15_character_ids_that_differ_by_case_apart(url: str) -> None:
    with connect(url) as conn:
        a, b = "001aaaaaaaaaaaa", "001AAAAAAAAAAAA"  # differ only by case: different checksums
        ss = _system(conn, "crm_three", "sf_id")
        _identity(conn, ss, a)
        _identity(conn, ss, b)
        assert _hits(conn, a) == {a}
        assert _hits(conn, b) == {b}
        conn.rollback()


def test_the_upgrade_marks_an_existing_salesforce_system_sf_id() -> None:
    """Data present at the baseline (0001) keeps matching as before: the file sets key_format for the row coded 'salesforce'."""
    with throwaway_database() as u:
        command.upgrade(alembic_config(u), "b0001")
        with connect(u) as conn:
            conn.execute(
                "INSERT INTO core.source_system (code, name, domain) VALUES ('salesforce', 'SF', 'crm')"
            )
            conn.execute(
                "INSERT INTO core.source_system (code, name, domain) VALUES ('servicenow', 'SN', 'ticketing')"
            )
            conn.commit()
        command.upgrade(alembic_config(u), "head")
        with connect(u) as conn:
            got = dict(conn.execute("SELECT code, key_format FROM core.source_system").fetchall())  # type: ignore[arg-type]
    assert got == {"salesforce": "sf_id", "servicenow": "plain"}


def test_every_omit_name_of_every_audit_trigger_is_a_column_of_its_table(url: str) -> None:
    """jsonb '-' ignores a misspelled name silently and audit_row must never fail a write, so a typo would put
    the PII back without a sign: check the trigger arguments against the catalog instead."""
    with connect(url) as conn:
        trigs = conn.execute(
            "SELECT t.tgrelid::regclass::text, t.tgname, t.tgargs, t.tgrelid "
            "FROM pg_trigger t WHERE NOT t.tgisinternal AND t.tgfoid = 'core.audit_row'::regproc"
        ).fetchall()
        assert len(trigs) > 20  # the triggers of the draft; the check below is not vacuous
        omitting = 0
        for table, name, raw, relid in trigs:
            args = [a.decode() for a in bytes(raw).split(b"\x00") if a]
            cols = {
                r[0]
                for r in conn.execute(
                    "SELECT attname FROM pg_attribute WHERE attrelid = %s AND attnum > 0 AND NOT attisdropped",
                    (relid,),
                ).fetchall()
            }
            keys, _, omitted = (
                (
                    args[: args.index("--omit")],
                    "--omit",
                    args[args.index("--omit") + 1 :],
                )
                if "--omit" in args
                else (args, None, [])
            )
            assert set(keys) <= cols, f"{table}.{name}: key column missing: {set(keys) - cols}"
            assert set(omitted) <= cols, (
                f"{table}.{name}: omit name is not a column: {set(omitted) - cols}"
            )
            if omitted:
                omitting += 1
        assert omitting == 3  # the three assignee triggers


def test_the_key_format_file_is_committed_on_its_own_and_a_rerun_finishes() -> None:
    """The source_system file runs (and commits) before the main file: a database that has only that part (the main
    file failed, or was never reached) is still at 0001, and the upgrade finishes it."""
    from pathlib import Path

    from tests.integration.conftest import REPO_ROOT

    first = Path(REPO_ROOT) / "migrations" / "sql" / "0002_review_fixes_key_format.sql"
    with throwaway_database() as u:
        command.upgrade(alembic_config(u), "b0001")
        with connect(u) as conn:
            conn.execute(
                "INSERT INTO core.source_system (code, name, domain) VALUES ('salesforce', 'SF', 'crm')"
            )
            conn.commit()
            conn.execute(first.read_text(encoding="utf-8"))  # type: ignore[arg-type]
            conn.commit()
            assert one(conn, "SELECT version_num FROM alembic_version") == "b0001"
            assert (
                one(conn, "SELECT key_format FROM core.source_system WHERE code = 'salesforce'")
                == "sf_id"
            )
        command.upgrade(alembic_config(u), "head")
        with connect(u) as conn:
            assert one(conn, "SELECT version_num FROM alembic_version") == "b0003"
            assert (
                one(
                    conn,
                    "SELECT convalidated FROM pg_constraint WHERE conname = 'source_system_key_format_check'",
                )
                is True
            )
            assert one(conn, "SELECT count(*) FROM pg_proc WHERE proname = 'claim_rebuild'") == 2
