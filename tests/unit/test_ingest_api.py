"""Ingest API behaviour with no database."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient

from cem.schemas.ingest import JobOut
from cem.schemas.pagination import decode_diff_cursor, decode_job_cursor, encode_cursor
from tests.conftest import READ_KEY, FakeEngine, auth

JOBS = "/api/v1/ingest/jobs"
FEED_ROW = {
    "feed_id": 1, "source_system_id": 10, "entity": "account", "lands_in": "landing",
    "is_enabled": True, "retired_at": None,
}  # fmt: skip


def test_writes_need_an_actor(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "manual", "source_system": "example_http", "entity": "items"}
    r = client.post(JOBS, json=body, headers=auth())
    assert r.status_code == 400 and r.json()["error"]["code"] == "actor_required"
    for path in ("/jobs/1/pause", "/jobs/1/resume", "/jobs/1/cancel"):
        assert client.post("/api/v1/ingest" + path, headers=auth()).status_code == 400
    for path in ("pause", "resume"):
        r = client.post(f"/api/v1/feeds/sf/account/{path}", headers=auth())
        assert r.status_code == 400
    assert fake_engine.conn.calls == []


def test_reads_need_a_key(client: TestClient, fake_engine: FakeEngine) -> None:
    for path in ("/jobs", "/jobs/1", "/jobs/1/controls", "/status", "/parity/1", "/parity/1/diffs"):
        assert client.get("/api/v1/ingest" + path).status_code == 401


def test_backfill_without_window_is_422(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "backfill", "source_system": "example_http", "entity": "items"}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "invalid_job_request"


def test_naive_window_is_rejected(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {
        "kind": "backfill", "source_system": "example_http", "entity": "items",
        "window_from": "2026-01-01T00:00:00", "window_to": "2026-02-01T00:00:00",
    }  # fmt: skip
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422


def test_unknown_loader_is_422(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "manual", "source_system": "nope", "entity": "nothing"}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422 and "no loader registered" in r.json()["error"]["message"]


def test_scheduled_kind_cannot_be_requested(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "scheduled", "source_system": "example_http", "entity": "items"}
    assert client.post(JOBS, json=body, headers=auth(actor="jane")).status_code == 422


def test_unregistered_feed_is_404(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "manual", "source_system": "example_http", "entity": "items"}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))  # fake db returns no feed row
    assert r.status_code == 404 and r.json()["error"]["code"] == "feed_not_registered"
    assert fake_engine.conn.calls[0][1] == {"actor": "dashboards/jane"}  # app/person reached it


def test_parity_against_a_purged_shadow_job_is_409(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    purged_at = datetime(2026, 11, 1, tzinfo=UTC)
    fake_engine.conn.script = {
        "FROM landing.feed f": [FEED_ROW],
        "j.kind = 'shadow'": [(10, "account", purged_at, "succeeded")],
    }
    body = {
        "kind": "parity", "source_system": "sf", "entity": "account",
        "parity": {"left": {"shadow_job_id": 5}, "right": {"source_system": "sf", "entity": "account"}},
    }  # fmt: skip
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "shadow_purged" and "2026-11-01" in err["message"]


def test_parity_cannot_compare_a_feed_with_itself(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.script = {
        "FROM landing.feed f": [FEED_ROW],
        "FROM core.source_system WHERE code": [(10,)],
    }
    side = {"source_system": "sf", "entity": "account"}
    body = {
        "kind": "parity",
        "source_system": "sf",
        "entity": "account",
        "parity": {"left": side, "right": side},
    }
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422 and "itself" in r.json()["error"]["message"]


def test_status_summary(client: TestClient, fake_engine: FakeEngine) -> None:
    fake_engine.conn.rows = [
        {
            "queued": 3,
            "queued_due": 2,
            "running": 1,
            "paused": 0,
            "expired_leases": 1,
            "oldest_due_age": None,
        }
    ]
    r = client.get("/api/v1/ingest/status", headers=auth())
    assert r.status_code == 200
    assert r.json() == {
        "queued": 3, "queued_due": 2, "running": 1, "paused": 0, "expired_leases": 1,
        "oldest_due_age": None,
    }  # fmt: skip


def test_unknown_job_and_parity_are_404(client: TestClient, fake_engine: FakeEngine) -> None:
    assert client.get("/api/v1/ingest/jobs/99", headers=auth()).status_code == 404
    r = client.get("/api/v1/ingest/parity/99", headers=auth())
    assert r.status_code == 404 and r.json()["error"]["code"] == "parity_not_found"
    assert client.get("/api/v1/ingest/parity/99/diffs", headers=auth()).status_code == 404


def test_feed_pause_and_resume_return_the_feed_state(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.script = {
        "v_feed_health": [
            {
                "source_system": "sf", "entity": "account", "is_enabled": False,
                "paused_until": None, "health": "paused",
            }
        ]
    }  # fmt: skip
    r = client.post("/api/v1/feeds/sf/account/pause", headers=auth(actor="jane"))
    assert r.status_code == 200
    assert r.json() == {
        "source_system": "sf", "entity": "account", "is_enabled": False,
        "paused_until": None, "health": "paused",
    }  # fmt: skip
    assert fake_engine.conn.calls[0][1] == {"actor": "dashboards/jane"}
    assert "is_enabled" in fake_engine.conn.calls[1][0]
    r = client.post("/api/v1/feeds/sf/account/resume", headers=auth(actor="jane"))
    assert r.status_code == 200 and "status" not in r.json()


def test_feed_path_params_are_bounded(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.post(f"/api/v1/feeds/{'a' * 101}/account/pause", headers=auth(actor="jane"))
    assert r.status_code == 422 and "path.source_system" in r.json()["error"]["fields"]
    assert fake_engine.conn.calls == []


def test_read_key_cannot_write(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "manual", "source_system": "example_http", "entity": "items"}
    r = client.post(JOBS, json=body, headers=auth(READ_KEY, actor="jane"))
    assert r.status_code == 403 and r.json()["error"]["code"] == "forbidden_scope"
    # 403 wins over the missing actor, and nothing reached the database
    r = client.post("/api/v1/ingest/jobs/1/cancel", headers=auth(READ_KEY))
    assert r.status_code == 403
    assert fake_engine.conn.calls == []
    # a read key still reads
    assert client.get("/api/v1/ingest/status", headers=auth(READ_KEY)).status_code in (200, 500)


# ---- jobs: page envelope, cursors, parity id ---------------------------------------------------

T0 = datetime(2026, 11, 20, 12, 0, 0, 123456, tzinfo=UTC)


def _job_row(job_id: int, **over: object) -> dict[str, object]:
    row: dict[str, object] = {
        "job_id": job_id, "kind": "manual", "source_system": "sf", "entity": "account",
        "status": "queued", "control_request": None, "priority": 100, "requested_by": "x/y",
        "start_watermark": None, "window_from": None, "window_to": None, "not_before": T0,
        "attempts": 0, "max_attempts": 5, "last_error": None, "created_at": T0,
        "started_at": None, "finished_at": None, "shadow_purged_at": None, "pages_done": None,
        "rows_done": None, "progress_watermark": None, "parity_id": None,
    }  # fmt: skip
    row.update(over)
    return row


def test_jobs_list_is_a_page_with_a_keyset_cursor(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(i) for i in (9, 8, 7)]}
    r = client.get(JOBS, params={"limit": 2}, headers=auth())
    assert r.status_code == 200
    body = r.json()
    assert [j["job_id"] for j in body["items"]] == [9, 8]
    assert decode_job_cursor(body["next_cursor"]) == (T0, 8)
    sql, params = fake_engine.conn.calls[1]
    assert "ORDER BY j.created_at DESC, j.job_id DESC" in sql and "OFFSET" not in sql
    assert params["limit"] == 3 and "after_at" not in params
    # the cursor goes back in as a (created_at, job_id) row comparison
    client.get(JOBS, params={"limit": 2, "cursor": body["next_cursor"]}, headers=auth())
    sql, params = fake_engine.conn.calls[3]
    assert "(j.created_at, j.job_id) < (:after_at, :after_id)" in sql
    assert (params["after_at"], params["after_id"]) == (T0, 8)


def test_jobs_last_page_has_no_cursor(client: TestClient, fake_engine: FakeEngine) -> None:
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(1)]}
    body = client.get(JOBS, headers=auth()).json()
    assert body["next_cursor"] is None and len(body["items"]) == 1


def test_jobs_filters_are_added_only_when_set(client: TestClient, fake_engine: FakeEngine) -> None:
    client.get(JOBS, params={"status": "paused", "source_system": "sf"}, headers=auth())
    sql, params = fake_engine.conn.calls[1]
    assert "j.status = :status" in sql and "s.code = :source_system" in sql
    assert "j.kind" not in sql.split("WHERE")[1] and "IS NULL" not in sql
    assert params["status"] == "paused" and params["source_system"] == "sf"


def test_jobs_bad_cursor_and_limits_are_422(client: TestClient, fake_engine: FakeEngine) -> None:
    for bad in ("!!!", "e30", encode_cursor({"t": "x", "i": 1}), "a" * 600):
        r = client.get(JOBS, params={"cursor": bad}, headers=auth())
        assert r.status_code == 422, bad
        assert r.json()["error"]["code"] in ("invalid_cursor", "validation_error")
    assert client.get(JOBS, params={"limit": 501}, headers=auth()).status_code == 422
    assert client.get(JOBS, params={"limit": 0}, headers=auth()).status_code == 422
    assert client.get(JOBS, params={"offset": 5}, headers=auth()).status_code == 200  # ignored
    assert client.get(JOBS, params={"status": "bogus"}, headers=auth()).status_code == 422
    assert client.get(JOBS, params={"entity": "e" * 101}, headers=auth()).status_code == 422


def test_job_carries_parity_id_and_joins_parity_run(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.script = {
        "FROM landing.ingest_job j": [_job_row(5, kind="parity", parity_id=77)]
    }
    r = client.get(f"{JOBS}/5", headers=auth())
    assert r.status_code == 200 and r.json()["parity_id"] == 77
    assert "LEFT JOIN landing.parity_run pr ON pr.job_id = j.job_id" in fake_engine.conn.calls[1][0]


def test_read_scope_callers_get_no_requested_by_operate_callers_keep_it(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(5, requested_by="ui/jane")]}
    # operate scope (the default key): the actor is shown, in the list and on one job
    assert client.get(JOBS, headers=auth()).json()["items"][0]["requested_by"] == "ui/jane"
    assert client.get(f"{JOBS}/5", headers=auth()).json()["requested_by"] == "ui/jane"
    # read scope: the field stays, its value is null
    page = client.get(JOBS, headers=auth(READ_KEY)).json()
    assert page["items"][0]["requested_by"] is None
    one = client.get(f"{JOBS}/5", headers=auth(READ_KEY))
    assert one.status_code == 200 and one.json()["requested_by"] is None
    assert (
        "ui/jane" not in one.text and "ui/jane" not in client.get(JOBS, headers=auth(READ_KEY)).text
    )


def test_unknown_request_fields_are_422_not_silently_dropped(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    # the typo that used to switch a feed off for good
    r = client.post(
        "/api/v1/feeds/sf/account/pause",
        json={"untill": "2999-01-01T00:00:00Z"},
        headers=auth(actor="jane"),
    )
    assert r.status_code == 422 and "body.untill" in r.json()["error"]["fields"]
    # the message names the rule next to the path (never the submitted value)
    assert "body.untill (extra_forbidden)" in r.json()["error"]["message"]
    assert "2999" not in r.text and fake_engine.conn.calls == []
    base = {"kind": "manual", "source_system": "example_http", "entity": "items"}
    for extra in ({"start_watermak": "x"}, {"priorty": 5}):
        r = client.post(JOBS, json={**base, **extra}, headers=auth(actor="jane"))
        assert r.status_code == 422 and r.json()["error"]["code"] == "validation_error"
    side = {"source_system": "sf", "entity": "account"}
    nested = {**base, "kind": "parity", "parity": {"left": side, "right": {**side, "entty": "x"}}}
    assert client.post(JOBS, json=nested, headers=auth(actor="jane")).status_code == 422
    nested = {**base, "kind": "parity", "parity": {"left": side, "right": side, "mode": "x"}}
    assert client.post(JOBS, json=nested, headers=auth(actor="jane")).status_code == 422


def test_feed_pause_until_must_be_in_the_future(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    r = client.post(
        "/api/v1/feeds/sf/account/pause",
        json={"until": "2020-01-01T00:00:00Z"},
        headers=auth(actor="jane"),
    )
    assert r.status_code == 422 and "body.until" in r.json()["error"]["fields"]
    assert fake_engine.conn.calls == []


PARITY_ROW = {
    "parity_id": 77, "job_id": 5, "status": "completed", "compare_mode": "payload_hash",
    "key_map": None, "left_source_system": "sf", "left_entity": "account",
    "left_shadow_job_id": None, "right_source_system": "sf", "right_entity": "account",
    "right_shadow_job_id": 4, "matched": 3, "missing_left": 0, "missing_right": 1,
    "differing": 1, "error": None, "started_at": T0, "finished_at": T0,
}  # fmt: skip


def test_parity_of_a_job(client: TestClient, fake_engine: FakeEngine) -> None:
    fake_engine.conn.script = {"WHERE p.job_id": [PARITY_ROW]}
    r = client.get(f"{JOBS}/5/parity", headers=auth())
    assert r.status_code == 200 and r.json()["parity_id"] == 77


def test_parity_of_a_job_without_a_run_is_404(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(f"{JOBS}/5/parity", headers=auth())  # no job at all
    assert r.status_code == 404 and r.json()["error"]["code"] == "job_not_found"
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(5)]}  # a job, no run
    r = client.get(f"{JOBS}/5/parity", headers=auth())
    assert r.status_code == 404 and r.json()["error"]["code"] == "parity_not_found"


def _diff(i: int, kind: str) -> dict[str, object]:
    return {
        "parity_diff_id": i, "diff_kind": kind, "left_key": "k", "right_key": None,
        "left_hash": b"\x01\x02", "right_hash": None,
    }  # fmt: skip


def test_parity_diffs_keyset_page(client: TestClient, fake_engine: FakeEngine) -> None:
    fake_engine.conn.script = {
        "WHERE p.parity_id": [PARITY_ROW],
        "FROM landing.parity_diff": [_diff(1, "hash_differs"), _diff(2, "missing_right")],
    }
    url = "/api/v1/ingest/parity/77/diffs"
    r = client.get(url, params={"limit": 1}, headers=auth())
    body = r.json()
    assert r.status_code == 200 and "offset" not in body and "next_offset" not in body
    assert [d["parity_diff_id"] for d in body["items"]] == [1]
    assert body["items"][0]["left_hash"] == "0102"
    assert decode_diff_cursor(body["next_cursor"]) == ("hash_differs", 1)
    client.get(url, params={"cursor": body["next_cursor"]}, headers=auth())
    sql, params = fake_engine.conn.calls[-1]
    assert "(diff_kind, parity_diff_id) > (:after_kind, :after_id)" in sql
    assert "ORDER BY diff_kind, parity_diff_id" in sql
    assert (params["after_kind"], params["after_id"]) == ("hash_differs", 1)
    assert client.get(url, params={"limit": 501}, headers=auth()).status_code == 422
    bad = client.get(url, params={"cursor": "zzz"}, headers=auth())
    assert bad.status_code == 422 and bad.json()["error"]["code"] == "invalid_cursor"


def test_conflicting_active_job_reports_the_active_job(app: object, client: TestClient) -> None:
    from fastapi import FastAPI

    from cem.ingestion.errors import ConflictingActiveJobError

    assert isinstance(app, FastAPI)

    @app.get("/_test/conflict")
    async def conflict() -> None:
        raise ConflictingActiveJobError("another window is active", active_job_id=42)

    r = client.get("/_test/conflict")
    assert r.status_code == 409
    err = r.json()["error"]
    assert err["code"] == "conflicting_active_job" and err["active_job_id"] == 42


def test_422_lists_field_paths_never_values(client: TestClient, fake_engine: FakeEngine) -> None:
    body = {"kind": "manual", "source_system": "SECRET-VALUE" * 20, "entity": "items"}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422
    err = r.json()["error"]
    assert err["fields"] == ["body.source_system"]
    assert "SECRET-VALUE" not in r.text


def test_there_are_no_delete_routes(client: TestClient) -> None:
    paths = client.app.openapi()["paths"]  # type: ignore[attr-defined]
    for path, ops in paths.items():
        if path.startswith("/api/v1/ingest"):
            assert "delete" not in ops, path


def test_job_carries_full_compare_progress_from_the_state_row(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fc = {
        "fc_phase": "sweep", "fc_seen_count": 90, "fc_live_count": 100, "fc_candidate_count": 10,
        "fc_deleted_count": 4, "fc_restarts": 1,
    }  # fmt: skip
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(5, **fc), _job_row(6)]}
    body = client.get(f"{JOBS}/5", headers=auth()).json()
    assert body["full_compare"] == {
        "phase": "sweep", "seen_count": 90, "live_count": 100, "candidate_count": 10,
        "deleted_count": 4, "restarts": 1,
    }  # fmt: skip
    assert (
        "LEFT JOIN landing.full_compare_state fc ON fc.job_id = j.job_id"
        in fake_engine.conn.calls[1][0]
    )
    plain = {**{k: None for k in fc}, "fc_seen_count": None}
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(6, **plain)]}
    assert client.get(f"{JOBS}/6", headers=auth()).json()["full_compare"] is None


def _control_row(i: int, action: str, outcome: str, **kw: object) -> dict[str, object]:
    return {
        "control_id": i, "action": action, "outcome": outcome, "actor": "dashboards/jane",
        "error_code": None, "request_id": "req-1", "at": T0, **kw,
    }  # fmt: skip


def test_job_controls_lists_the_history_oldest_first(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    fake_engine.conn.script = {
        "FROM landing.ingest_job j": [_job_row(5)],
        "FROM landing.ingest_job_control": [
            _control_row(1, "pause", "requested"),
            _control_row(2, "pause", "honoured"),
            _control_row(3, "resume", "refused", error_code="invalid_job_state", request_id=None),
        ],
    }
    r = client.get(f"{JOBS}/5/controls", headers=auth())
    assert r.status_code == 200
    body = r.json()
    assert body["job_id"] == 5
    assert [(c["control_id"], c["outcome"]) for c in body["items"]] == [
        (1, "requested"), (2, "honoured"), (3, "refused"),
    ]  # fmt: skip
    assert body["items"][2]["error_code"] == "invalid_job_state"
    assert body["next_cursor"] is None
    assert "ORDER BY control_id" in fake_engine.conn.calls[-1][0]  # keyset on the id, not on `at`


def test_job_controls_needs_the_operate_scope(client: TestClient, fake_engine: FakeEngine) -> None:
    """The history names the people who acted: a read key gets 403 and nothing reaches the database."""
    r = client.get(f"{JOBS}/5/controls", headers=auth(READ_KEY))
    assert r.status_code == 403 and r.json()["error"]["code"] == "forbidden_scope"
    r = client.get(f"{JOBS}/5/controls", headers=auth(READ_KEY, actor="jane"))
    assert r.status_code == 403
    assert fake_engine.conn.calls == []
    assert client.get(f"{JOBS}/5/controls").status_code == 401  # no key at all


def test_job_controls_is_keyset_paged_on_control_id(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    from cem.schemas.pagination import decode_control_cursor, encode_control_cursor

    fake_engine.conn.script = {
        "FROM landing.ingest_job j": [_job_row(5)],
        "FROM landing.ingest_job_control": [
            _control_row(i, "pause", "requested") for i in (1, 2, 3)
        ],
    }
    r = client.get(f"{JOBS}/5/controls", params={"limit": 2}, headers=auth())
    body = r.json()
    assert [c["control_id"] for c in body["items"]] == [1, 2]
    assert decode_control_cursor(body["next_cursor"]) == 2
    sql, params = fake_engine.conn.calls[-1]
    assert params["limit"] == 3 and "control_id >" not in sql  # first page: no lower bound
    r = client.get(
        f"{JOBS}/5/controls", params={"cursor": encode_control_cursor(2)}, headers=auth()
    )
    assert r.status_code == 200
    sql, params = fake_engine.conn.calls[-1]
    assert "control_id > :after_id" in sql and params["after_id"] == 2
    assert (
        client.get(f"{JOBS}/5/controls", params={"cursor": "junk"}, headers=auth()).status_code
        == 422
    )
    assert (
        client.get(f"{JOBS}/5/controls", params={"limit": 501}, headers=auth()).status_code == 422
    )
    assert client.get(f"{JOBS}/5/controls", params={"limit": 0}, headers=auth()).status_code == 422


def test_the_control_routes_answer_a_busy_job_with_409_job_busy_and_retry_after(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, fake_engine: FakeEngine
) -> None:
    from cem.ingestion import service
    from cem.ingestion.errors import JobBusyError

    async def busy(engine: object, actor: str, job_id: int, action: str, **kw: object) -> None:
        raise JobBusyError("job is busy; retry")

    monkeypatch.setattr(service, "control_job_view", busy)
    for verb in ("pause", "resume", "cancel"):
        r = client.post(f"{JOBS}/5/{verb}", headers=auth(actor="jane"))
        assert r.status_code == 409 and r.json()["error"]["code"] == "job_busy", verb
        assert int(r.headers["Retry-After"]) >= 1
    # a plain invalid state keeps its own code and sends no Retry-After
    from cem.ingestion.errors import InvalidJobStateError

    async def invalid(engine: object, actor: str, job_id: int, action: str, **kw: object) -> None:
        raise InvalidJobStateError("job is succeeded")

    monkeypatch.setattr(service, "control_job_view", invalid)
    r = client.post(f"{JOBS}/5/pause", headers=auth(actor="jane"))
    assert r.json()["error"]["code"] == "invalid_job_state" and "Retry-After" not in r.headers


def test_job_controls_of_an_unknown_job_is_404(client: TestClient, fake_engine: FakeEngine) -> None:
    r = client.get(f"{JOBS}/5/controls", headers=auth())
    assert r.status_code == 404 and r.json()["error"]["code"] == "job_not_found"


def test_job_controls_is_in_the_openapi_document(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    op = spec["paths"]["/api/v1/ingest/jobs/{job_id}/controls"]["get"]
    assert op["summary"] and "JobControlList" in str(op["responses"]["200"])
    assert "403" in op["responses"]  # operate scope
    spec_pause = spec["paths"]["/api/v1/ingest/jobs/{job_id}/pause"]["post"]
    assert "job_busy" in str(spec_pause["responses"]["409"])


# ---- far-future pause and control characters (G11, G12) ----------------------------------------


@pytest.mark.parametrize("until", ["9999-12-31T23:59:59-05:00", "2200-01-01T00:00:00Z"])
def test_pause_until_far_in_the_future_is_422(
    client: TestClient, fake_engine: FakeEngine, until: str
) -> None:
    r = client.post(
        "/api/v1/feeds/sf/account/pause", json={"until": until}, headers=auth(actor="jane")
    )
    assert r.status_code == 422 and "body.until" in r.json()["error"]["fields"]
    assert fake_engine.conn.calls == []


def test_pause_until_within_ten_years_is_accepted(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    until = (datetime.now(UTC) + timedelta(days=3000)).isoformat()
    r = client.post(
        "/api/v1/feeds/sf/account/pause", json={"until": until}, headers=auth(actor="jane")
    )
    assert r.status_code != 422


async def test_the_service_refuses_an_until_beyond_ten_years() -> None:
    from cem.ingestion import service
    from cem.ingestion.errors import InvalidJobRequestError

    far = datetime.now(UTC) + timedelta(days=3700)
    with pytest.raises(InvalidJobRequestError, match="at most 3650 days"):
        await service.pause_feed(FakeEngine(), "cli/jane", "sf", "a", far)  # type: ignore[arg-type]
    near = datetime.now(UTC) + timedelta(days=3600)
    await service.pause_feed(FakeEngine(), "cli/jane", "sf", "a", near)  # type: ignore[arg-type]


_CC = ["a\x00b", "a\x01b", "a\x7fb", "a\x85b"]


@pytest.mark.parametrize("bad", _CC)
def test_control_characters_are_422_never_500(
    client: TestClient, fake_engine: FakeEngine, bad: str
) -> None:
    from urllib.parse import quote

    h = auth(actor="jane")
    enc = quote(bad, safe="")
    cases = [
        client.get("/api/v1/customers/lookup", params={"key": "x"}, headers=h),  # control: ok
        client.get(f"/api/v1/customers/lookup?key={enc}", headers=h),
        client.get(f"{JOBS}?source_system={enc}", headers=h),
        client.get(f"{JOBS}?entity={enc}", headers=h),
        client.get(f"{JOBS}?cursor={enc}", headers=h),
        client.post(f"/api/v1/feeds/{enc}/account/pause", headers=h),
        client.post(f"/api/v1/feeds/sf/{enc}/resume", headers=h),
    ]
    for body in (
        {"kind": "manual", "source_system": bad, "entity": "items"},
        {"kind": "manual", "source_system": "sf", "entity": bad},
        {"kind": "manual", "source_system": "sf", "entity": "x", "start_watermark": bad},
        {
            "kind": "parity", "source_system": "sf", "entity": "x",
            "parity": {"left": {"source_system": bad, "entity": "a"}, "right": {"entity": bad}},
        },
        {"kind": "parity", "source_system": "sf", "entity": "x",
         "parity": {"left": {"shadow_job_id": 1}, "right": {"shadow_job_id": 2}, "key_map": bad}},
    ):  # fmt: skip
        cases.append(client.post(JOBS, json=body, headers=h))
    assert cases[0].status_code != 422
    for r in cases[1:]:
        assert r.status_code == 422, (r.request.url, r.text)
        assert r.json()["error"]["code"] == "validation_error" and r.json()["error"]["fields"]
        assert bad not in r.text and "\\u0000" not in r.text


def test_safe_text_also_refuses_a_lone_surrogate() -> None:
    from pydantic import TypeAdapter, ValidationError

    from cem.schemas.types import SafeText

    ta = TypeAdapter(SafeText)
    assert ta.validate_python("sf account") == "sf account"
    for bad in ("a\x00b", "a\ud800b"):
        with pytest.raises(ValidationError) as err:
            ta.validate_python(bad)
        assert "control characters" in str(err.value)


# ---- round 5 minors 9, 10, 12, 13, 16 ----------------------------------------------------------


def _fake_start(monkeypatch: pytest.MonkeyPatch, merged: tuple[str, ...]) -> dict[str, object]:
    from cem.ingestion import service

    seen: dict[str, object] = {}

    async def fake(engine: object, actor: str, **kw: object) -> service.StartResult:
        seen.update(kw)
        job = JobOut.model_validate(_job_row(7))
        return service.StartResult(7, "queued", False, True, merged, job)

    monkeypatch.setattr(service, "start_job", fake)
    return seen


def test_start_passes_the_requests_wide_event_so_the_merge_audit_links(
    client: TestClient, fake_engine: FakeEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen = _fake_start(monkeypatch, ())
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(7)]}
    body = {"kind": "manual", "source_system": "sf", "entity": "account"}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 200
    wide = seen["wide_event"]
    assert isinstance(wide, dict) and wide["job_id"] == 7  # the very dict the request logs from
    assert "merged_fields" in r.json() and r.json()["merged_fields"] is None  # null, not absent


def test_started_answer_names_the_fields_a_merge_changed(
    client: TestClient, fake_engine: FakeEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_start(monkeypatch, ("priority", "not_before"))
    fake_engine.conn.script = {"FROM landing.ingest_job j": [_job_row(7)]}
    body = {"kind": "manual", "source_system": "sf", "entity": "account"}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.json()["merged_fields"] == ["priority", "not_before"]


def _rules(r: object) -> str:
    return r.json()["error"]["message"]  # type: ignore[attr-defined,no-any-return]


def test_the_422_names_the_rule_that_failed(client: TestClient, fake_engine: FakeEngine) -> None:
    h = auth(actor="jane")
    far = (datetime.now(UTC) + timedelta(days=3700)).isoformat()
    cases = {
        "body.until (until_in_past)": "2020-01-01T00:00:00Z",
        "body.until (until_too_far)": far,
    }
    for expected, until in cases.items():
        r = client.post("/api/v1/feeds/sf/account/pause", json={"until": until}, headers=h)
        assert r.status_code == 422 and expected in _rules(r), r.text
    body = {"kind": "manual", "source_system": "sf\x00", "entity": "account"}
    r = client.post(JOBS, json=body, headers=h)
    assert "body.source_system (control_characters)" in _rules(r)
    assert "sf" not in _rules(r).replace("source_system", "")  # the value is never echoed


def test_a_too_long_optional_value_is_refused_by_its_length_not_scanned() -> None:
    """The limit runs before the control-character scan on optional fields too."""
    from pydantic import ValidationError

    from cem.schemas.ingest import JobCreate, SideIn

    with pytest.raises(ValidationError) as err:
        SideIn(source_system="\x00" * 101)
    assert [e["type"] for e in err.value.errors()] == ["string_too_long"]
    with pytest.raises(ValidationError) as err:
        JobCreate(kind="manual", source_system="sf", entity="a", start_watermark="\x00" * 501)
    assert [e["type"] for e in err.value.errors()] == ["string_too_long"]
    with pytest.raises(ValidationError) as err:
        SideIn(source_system="\x00")
    assert [e["type"] for e in err.value.errors()] == ["control_characters"]


def test_the_control_character_scan_is_not_quadratic_on_a_huge_value() -> None:
    import time

    from pydantic import TypeAdapter, ValidationError

    from cem.schemas.types import SafeName

    ta = TypeAdapter(SafeName | None)
    t0 = time.perf_counter()
    with pytest.raises(ValidationError):
        ta.validate_python("a" * 10_000_000)
    assert time.perf_counter() - t0 < 0.2  # refused by length: the 10 MB are never scanned


def test_an_empty_start_watermark_is_422_and_would_otherwise_reload_everything(
    client: TestClient, fake_engine: FakeEngine
) -> None:
    body = {"kind": "manual", "source_system": "sf", "entity": "account", "start_watermark": ""}
    r = client.post(JOBS, json=body, headers=auth(actor="jane"))
    assert r.status_code == 422 and "body.start_watermark" in r.json()["error"]["fields"]
    assert fake_engine.conn.calls == []


def test_the_pause_limit_is_documented_in_days(client: TestClient) -> None:
    spec = client.get("/openapi.json").json()
    desc = spec["components"]["schemas"]["FeedPause"]["properties"]["until"]["description"]
    assert "3650 days" in desc


async def test_the_service_refuses_an_empty_start_watermark_and_control_characters() -> None:
    from cem.ingestion import service
    from cem.ingestion.errors import InvalidJobRequestError

    with pytest.raises(InvalidJobRequestError, match="must not be empty"):
        service.validate_request("manual", "", None, None, None)
    with pytest.raises(InvalidJobRequestError, match="start_watermark must not contain control"):
        service.validate_request("manual", "a\x00", None, None, None)
    with pytest.raises(InvalidJobRequestError, match="source_system must not contain control"):
        await service.resume_feed(FakeEngine(), "cli/jane", "a\udcffb", "x")  # type: ignore[arg-type]
    with pytest.raises(InvalidJobRequestError, match="entity must not contain control"):
        await service.pause_feed(FakeEngine(), "cli/jane", "sf", "a\nb", None)  # type: ignore[arg-type]
    with pytest.raises(InvalidJobRequestError, match="key_map is longer than 100"):
        spec = service.ParitySpec(
            service.SideSpec(shadow_job_id=1), service.SideSpec(shadow_job_id=2), key_map="k" * 101
        )
        service.validate_request("parity", None, None, None, spec)
