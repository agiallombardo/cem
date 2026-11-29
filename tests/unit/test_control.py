from datetime import UTC, datetime, timedelta

import pytest

from cem.config import Settings
from cem.ingestion.errors import InvalidJobRequestError, InvalidJobStateError
from cem.ingestion.jobs import control_plan
from cem.ingestion.service import ParitySpec, SideSpec, validate_request

T0 = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("action", "status", "control", "step"),
    [
        ("pause", "queued", None, "pause_queued"),
        ("pause", "running", None, "request_pause"),
        ("pause", "running", "pause", "noop"),
        ("pause", "paused", None, "noop"),
        ("cancel", "queued", None, "cancel_now"),
        ("cancel", "paused", None, "cancel_now"),
        ("cancel", "running", None, "request_cancel"),
        ("cancel", "running", "pause", "request_cancel"),  # a cancel overrides a pending pause
        ("cancel", "cancelled", None, "noop"),
        ("resume", "paused", None, "resume_paused"),
        ("resume", "running", "pause", "clear_pause_request"),
        ("resume", "queued", None, "noop"),
        # a request left on a queued job is stale: resume clears it, cancel cancels regardless,
        # pause pauses it (clearing the request)
        ("resume", "queued", "pause", "clear_pause_request"),
        ("resume", "queued", "cancel", "clear_pause_request"),
        ("cancel", "queued", "cancel", "cancel_now"),
        ("cancel", "queued", "pause", "cancel_now"),
        ("pause", "queued", "pause", "pause_queued"),
    ],
)
def test_control_plan(action: str, status: str, control: str | None, step: str) -> None:
    assert control_plan(action, status, control) == step  # type: ignore[arg-type]


def test_terminal_refusals_use_proper_past_tenses() -> None:
    for action, word in (("pause", "paused"), ("resume", "resumed"), ("cancel", "cancelled")):
        with pytest.raises(InvalidJobStateError, match=f"it cannot be {word}$"):
            control_plan(action, "succeeded", None)  # type: ignore[arg-type]


@pytest.mark.parametrize("status", ["queued", "running", "paused"])
def test_a_parity_job_cannot_be_paused_but_can_be_cancelled(status: str) -> None:
    with pytest.raises(InvalidJobStateError, match="parity"):
        control_plan("pause", status, None, "parity")
    step = control_plan("cancel", status, None, "parity")
    assert step == ("request_cancel" if status == "running" else "cancel_now")


@pytest.mark.parametrize(
    ("action", "status", "control"),
    [
        ("pause", "succeeded", None),
        ("resume", "failed", None),
        ("cancel", "succeeded", None),
        ("pause", "running", "cancel"),
        ("resume", "running", "cancel"),
    ],
)
def test_control_plan_refuses(action: str, status: str, control: str | None) -> None:
    with pytest.raises(InvalidJobStateError):
        control_plan(action, status, control)  # type: ignore[arg-type]


def test_backfill_requires_an_ordered_aware_window() -> None:
    validate_request("backfill", None, T0, T0 + timedelta(days=1), None)
    for args in [(None, None), (T0, None), (T0 + timedelta(days=1), T0), (T0, T0)]:
        with pytest.raises(InvalidJobRequestError):
            validate_request("backfill", None, args[0], args[1], None)
    with pytest.raises(InvalidJobRequestError, match="offset"):
        validate_request("backfill", None, datetime(2026, 1, 1), datetime(2026, 1, 2), None)


def test_backfill_window_is_bounded_so_chunking_cannot_overflow() -> None:
    now = datetime(2026, 11, 29, tzinfo=UTC)
    ok_to = now + timedelta(days=366)
    validate_request("backfill", None, now, ok_to, None, now=now)
    with pytest.raises(InvalidJobRequestError, match="366 days ahead"):
        validate_request("backfill", None, now, ok_to + timedelta(seconds=1), None, now=now)
    with pytest.raises(InvalidJobRequestError, match="1970"):
        validate_request(
            "backfill", None, datetime(1969, 12, 31, tzinfo=UTC), datetime(1970, 1, 2, tzinfo=UTC),
            None, now=now,
        )  # fmt: skip
    far = datetime(9999, 12, 30, tzinfo=UTC)  # chunking near datetime.max would overflow
    with pytest.raises(InvalidJobRequestError):
        validate_request("backfill", None, far - timedelta(days=1), far, None)


def test_window_and_start_watermark_only_where_allowed() -> None:
    with pytest.raises(InvalidJobRequestError):
        validate_request("manual", None, T0, T0 + timedelta(days=1), None)
    with pytest.raises(InvalidJobRequestError):
        validate_request("backfill", "w", T0, T0 + timedelta(days=1), None)
    validate_request("manual", "w", None, None, None)
    validate_request("shadow", "w", None, None, None)


def test_parity_rules() -> None:
    cur = SideSpec("sf", "account")
    shadow = SideSpec(shadow_job_id=5)
    validate_request("parity", None, None, None, ParitySpec(shadow, cur))
    with pytest.raises(InvalidJobRequestError):  # parity settings missing
        validate_request("parity", None, None, None, None)
    with pytest.raises(InvalidJobRequestError):  # settings on a non-parity job
        validate_request("manual", None, None, None, ParitySpec(shadow, cur))
    with pytest.raises(InvalidJobRequestError, match="two shadow runs"):
        validate_request("parity", None, None, None, ParitySpec(shadow, cur, "projection_hash"))
    validate_request(
        "parity", None, None, None, ParitySpec(shadow, SideSpec(shadow_job_id=6), "projection_hash")
    )
    with pytest.raises(InvalidJobRequestError, match="no key map"):
        validate_request("parity", None, None, None, ParitySpec(shadow, cur, key_map="nope"))
    with pytest.raises(InvalidJobRequestError):
        validate_request("scheduled", None, None, None, None)


def test_shadow_retention_setting_is_at_least_30_days() -> None:
    assert Settings(_env_file=None).shadow_retention_days == 30  # type: ignore[call-arg]
    assert Settings(_env_file=None, shadow_retention_days=90).shadow_retention_days == 90  # type: ignore[call-arg]
    with pytest.raises(ValueError):
        Settings(_env_file=None, shadow_retention_days=29)  # type: ignore[call-arg]
