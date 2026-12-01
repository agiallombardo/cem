import pytest

from cem.ingestion import parity
from cem.ingestion.hashing import payload_hash
from cem.ingestion.parity import diff_sides, get_key_map, register_key_map

H = payload_hash


def h(v: int) -> bytes:
    return H({"v": v})


def kinds(result) -> list[tuple[str, str | None, str | None]]:
    return [(d.kind, d.left_key, d.right_key) for d in result.diffs]


def test_identical_sides_match() -> None:
    r = diff_sides({"a": h(1), "b": h(2)}, {"a": h(1), "b": h(2)})
    assert (r.matched, r.missing_left, r.missing_right, r.differing) == (2, 0, 0, 0)
    assert r.diffs == []


def test_missing_on_both_sides_and_differing() -> None:
    left = {"only_left": h(1), "same": h(2), "chg": h(3)}
    right = {"only_right": h(9), "same": h(2), "chg": h(4)}
    r = diff_sides(left, right)
    assert (r.matched, r.missing_left, r.missing_right, r.differing) == (1, 1, 1, 1)
    assert kinds(r) == [
        ("hash_differs", "chg", "chg"),
        ("missing_right", "only_left", None),
        ("missing_left", None, "only_right"),
    ]
    differs = r.diffs[0]
    assert differs.left_hash == h(3) and differs.right_hash == h(4)
    ml, mr = r.diffs[2], r.diffs[1]
    assert ml.left_hash is None and ml.right_hash == h(9)  # missing_left: left_* NULL, right_* set
    assert mr.right_hash is None and mr.left_hash == h(1)  # missing_right: the reverse


def test_empty_sides() -> None:
    r = diff_sides({}, {"x": h(1)})
    assert (r.matched, r.missing_left) == (0, 1)
    assert diff_sides({}, {}).diffs == []


def test_key_map_translates_left_keys_to_right_keys() -> None:
    legacy = {"LEG-1": h(1), "LEG-2": h(2), "LEG-3": h(3)}
    new = {"N1": h(1), "N2": h(99), "N4": h(4)}
    mapping = {"LEG-1": "N1", "LEG-2": "N2", "LEG-3": None}
    r = diff_sides(legacy, new, mapping.get)
    assert (r.matched, r.differing, r.missing_right, r.missing_left) == (1, 1, 1, 1)
    assert kinds(r) == [
        ("hash_differs", "LEG-2", "N2"),
        ("missing_right", "LEG-3", None),  # the map has no counterpart for it
        ("missing_left", None, "N4"),
    ]


def test_mapped_key_absent_on_the_right_is_missing_right() -> None:
    r = diff_sides({"a": h(1)}, {"b": h(1)}, lambda k: "zzz")
    assert (r.missing_right, r.missing_left) == (1, 1)


def test_a_map_that_is_not_one_to_one_is_refused() -> None:
    with pytest.raises(ValueError, match="not one-to-one"):
        diff_sides({"a": h(1), "b": h(1)}, {"x": h(1)}, lambda k: "x")


def test_two_left_keys_on_one_right_key_are_refused_even_when_it_is_absent_on_the_right() -> None:
    # the SQL path stores the mapped key in a unique index, present on the right or not
    with pytest.raises(ValueError, match="not one-to-one"):
        diff_sides({"a": h(1), "b": h(1)}, {"x": h(1)}, lambda k: "gone")
    with pytest.raises(ValueError, match="not one-to-one"):
        diff_sides({"a": h(1), "b": h(1), "c": h(2)}, {}, lambda k: "gone" if k != "c" else None)


def test_unmapped_left_keys_never_collide() -> None:
    r = diff_sides({"a": h(1), "b": h(1)}, {"x": h(1)}, lambda k: None)
    assert (r.missing_right, r.missing_left) == (2, 1)


def test_projection_hashes_ignore_fields_outside_the_projection() -> None:
    """Parity on normalized projections: raw payloads differ, projections agree."""
    legacy = {"status": "Open", "legacy_only": 1, "id": "L1"}
    new = {"state": "open", "new_only": "x", "ref": "L1"}

    def project_legacy(p: dict) -> dict:
        return {"id": p["id"], "open": p["status"].lower() == "open"}

    def project_new(p: dict) -> dict:
        return {"id": p["ref"], "open": p["state"] == "open"}

    assert H(legacy) != H(new)  # raw hashes would call these different
    r = diff_sides({"L1": H(project_legacy(legacy))}, {"L1": H(project_new(new))})
    assert r.matched == 1 and r.diffs == []


def test_key_map_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(parity, "_KEY_MAPS", {})

    @register_key_map("legacy_to_new_ticket")
    def fn(key: str) -> str | None:
        return key.removeprefix("LEG-")

    assert get_key_map("legacy_to_new_ticket")("LEG-7") == "7"
    with pytest.raises(ValueError, match="already registered"):
        register_key_map("legacy_to_new_ticket")(fn)
    with pytest.raises(KeyError):
        get_key_map("nope")


def test_uncovered_gaps_after_committed_slices() -> None:
    from cem.ingestion.parity_store import uncovered

    assert uncovered([]) == [(None, None)]
    assert uncovered([(None, None)]) == []
    assert uncovered([(None, "b"), ("b", "d")]) == [("d", None)]
    assert uncovered([("b", "d"), ("d", "f")]) == [(None, "b"), ("f", None)]
    assert uncovered([(None, "b"), ("d", "f"), ("f", None)]) == [("b", "d")]


def test_failure_text_is_value_free() -> None:
    from types import SimpleNamespace

    from cem.ingestion.parity_store import ParityFailure, describe_failure

    assert (
        describe_failure(ParityFailure("key map is not one-to-one"))
        == "ParityFailure: key map is not one-to-one"
    )
    assert describe_failure(ValueError("secret key K-1")) == "ValueError: parity run failed"

    class DbError(Exception):
        pass

    orig = DbError("DETAIL: Key (k)=(secret) already exists")
    orig.diag = SimpleNamespace(sqlstate="23505", message_primary="duplicate key value")  # type: ignore[attr-defined]
    wrapper = Exception("wrapped (secret)")
    wrapper.orig = orig  # type: ignore[attr-defined]
    text = describe_failure(wrapper)
    assert text == "DbError [23505]: duplicate key value" and "secret" not in text


def test_parity_failure_text_for_a_data_exception_drops_the_server_message() -> None:
    """SQLSTATE class 22 quotes the offending value in its primary message (22P02: invalid input
    syntax for type integer: "K-1"): neither the message nor str(orig) is stored. The parity run and
    the runner share ONE helper, so they say the same thing."""
    from types import SimpleNamespace

    from cem.ingestion.parity_store import describe_failure
    from cem.ingestion.runner import describe_error

    class DbError(Exception):
        pass

    orig = DbError('DETAIL: invalid input syntax for type integer: "K-1"')
    orig.diag = SimpleNamespace(  # type: ignore[attr-defined]
        sqlstate="22P02", message_primary='invalid input syntax for type integer: "K-1"'
    )
    wrapper = Exception("wrapped (K-1)")
    wrapper.orig = orig  # type: ignore[attr-defined]
    text = describe_failure(wrapper)
    assert text == "DbError [22P02]: database error"
    assert "K-1" not in text and "invalid input" not in text
    assert text == describe_error(wrapper)


def test_validate_request_caps_and_bounds() -> None:
    from datetime import UTC, datetime, timedelta

    from cem.ingestion.errors import InvalidJobRequestError
    from cem.ingestion.service import ParitySpec, SideSpec, validate_request

    t0 = datetime(2024, 1, 1, tzinfo=UTC)
    validate_request("backfill", None, t0, t0 + timedelta(days=800), None, max_backfill_days=800)
    with pytest.raises(InvalidJobRequestError, match="800 days"):
        validate_request(
            "backfill", None, t0, t0 + timedelta(days=801), None, max_backfill_days=800
        )
    with pytest.raises(InvalidJobRequestError, match="at most 100"):
        validate_request("manual", None, None, None, None, priority=101, max_priority=100)
    validate_request("manual", None, None, None, None, priority=100, max_priority=100)
    same = SideSpec(shadow_job_id=5)
    with pytest.raises(InvalidJobRequestError, match="different shadow jobs"):
        validate_request("parity", None, None, None, ParitySpec(same, same))
    long = "x" * 101
    with pytest.raises(InvalidJobRequestError) as info:
        validate_request(
            "parity", None, None, None, ParitySpec(SideSpec(long, "e"), SideSpec(shadow_job_id=1))
        )
    assert long not in str(info.value)


# ---- run_parity log events --------------------------------------------------------------------


class _FakeParityStore:
    def __init__(self, conn: object) -> None: ...

    async def get_run(self, job_id: int) -> object:
        return None

    async def job_gate(self, job_id: int, owner: str) -> tuple[str, None]:
        return "continue", None


class _FakeLandingStore:
    conn = None

    async def end_job(self, *args: object) -> None: ...


def _fake_uow(actor: str):  # type: ignore[no-untyped-def]
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def uow(a: str):  # type: ignore[no-untyped-def]
        yield _FakeLandingStore()

    return uow(actor)


async def test_parity_failed_is_logged_with_error_fields_and_the_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from structlog.testing import capture_logs

    from cem.ingestion import parity_store
    from tests.unit.fakes import make_job

    async def boom(*args: object) -> None:
        raise parity_store.ParityFailure("the key map is not registered in this worker")

    failed_jobs: list[tuple[int, str | None]] = []

    class _FakeJobStore:
        def __init__(self, conn: object) -> None: ...

        async def fail(self, job_id: int, owner: str, error: str | None) -> bool:
            failed_jobs.append((job_id, error))
            return True

    monkeypatch.setattr(parity_store, "_execute", boom)
    monkeypatch.setattr(parity_store, "ParityStore", _FakeParityStore)
    monkeypatch.setattr(parity_store, "JobStore", _FakeJobStore)
    with capture_logs() as events:
        result = await parity_store.run_parity(make_job(job_id=9, kind="parity"), _fake_uow)
    assert result.status == "failed"
    # The job ends through JobStore.fail (it counts an attempt), not LandingStore.end_job.
    assert failed_jobs == [(9, result.error)]
    assert [e["event"] for e in events] == ["parity_started", "parity_failed"]
    failed = events[1]
    assert failed["log_level"] == "error"
    assert failed["error_type"] == "ParityFailure" and failed["error_code"] == "parity_failure"
    assert isinstance(failed["exc_info"], parity_store.ParityFailure)
    assert failed["frames"] and failed["duration_ms"] >= 0 and failed["job_id"] == 9


async def test_parity_started_and_finished_are_logged_with_durations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from structlog.testing import capture_logs

    from cem.ingestion import parity_store
    from tests.unit.fakes import make_job

    counts = parity_store.Counts(
        left_total=5, right_total=4, matched=3, missing_left=1, missing_right=2, differing=1
    )

    from types import SimpleNamespace

    async def ok(*args: object) -> tuple[str, object, object]:
        return "succeeded", counts, SimpleNamespace(parity_id=1, key_map=None)

    monkeypatch.setattr(parity_store, "_execute", ok)
    with capture_logs() as events:
        await parity_store.run_parity(make_job(job_id=9, kind="parity", attempts=1), _fake_uow)
    started, finished = events
    assert started["event"] == "parity_started" and started["attempt"] == 2
    assert finished["event"] == "parity_finished"
    assert (finished["rows_received"], finished["rows_changed"], finished["rows_rejected"]) == (
        9,
        1,
        0,
    )
    assert finished["duration_ms"] >= 0


@pytest.mark.parametrize(
    "exc",
    [ConnectionResetError("server closed the connection"), TimeoutError(), RuntimeError("40P01")],
)
async def test_a_transient_parity_error_is_retryable_and_closes_nothing(
    monkeypatch: pytest.MonkeyPatch, exc: Exception
) -> None:
    """A dropped connection, a deadlock or a timeout is not a configuration failure: the run stays
    open and the job is not ended, so the worker's backoff requeues it and it resumes."""
    from cem.ingestion import parity_store
    from tests.unit.fakes import make_job

    async def boom(*args: object) -> None:
        raise exc

    writes: list[str] = []

    class _Recording(_FakeParityStore):
        async def finish_run(self, *args: object, **kwargs: object) -> None:
            writes.append("finish_run")

    class _FakeJobStore:
        def __init__(self, conn: object) -> None: ...

        async def fail(self, *args: object) -> bool:
            writes.append("fail")
            return True

    def no_uow(actor: str):  # type: ignore[no-untyped-def]
        writes.append("transaction")
        return _fake_uow(actor)

    monkeypatch.setattr(parity_store, "_execute", boom)
    monkeypatch.setattr(parity_store, "ParityStore", _Recording)
    monkeypatch.setattr(parity_store, "JobStore", _FakeJobStore)
    result = await parity_store.run_parity(make_job(job_id=9, kind="parity"), no_uow)
    assert result.status == "failed" and result.retryable
    assert result.error == f"{type(exc).__name__}: parity run failed"  # value-free text
    assert writes == []  # no transaction opened: nothing closed, nothing failed


@pytest.mark.parametrize(
    "exc_name", ["ShadowNotReadyError", "ShadowPurgedError", "InvalidJobRequestError"]
)
async def test_a_deliberate_refusal_is_not_retried(
    monkeypatch: pytest.MonkeyPatch, exc_name: str
) -> None:
    from cem.ingestion import errors, parity_store
    from tests.unit.fakes import make_job

    async def boom(*args: object) -> None:
        raise getattr(errors, exc_name)("refused")

    failed: list[int] = []

    class _FakeJobStore:
        def __init__(self, conn: object) -> None: ...

        async def fail(self, job_id: int, *args: object) -> bool:
            failed.append(job_id)
            return True

    monkeypatch.setattr(parity_store, "_execute", boom)
    monkeypatch.setattr(parity_store, "ParityStore", _FakeParityStore)
    monkeypatch.setattr(parity_store, "JobStore", _FakeJobStore)
    result = await parity_store.run_parity(make_job(job_id=9, kind="parity"), _fake_uow)
    assert result.status == "failed" and not result.retryable and failed == [9]
