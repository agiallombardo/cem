"""Cursors: exact key set per list and strict base64 (a cursor of another list is refused)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from cem.schemas.pagination import (
    InvalidCursorError,
    decode_control_cursor,
    decode_diff_cursor,
    decode_job_cursor,
    encode_control_cursor,
    encode_cursor,
    encode_diff_cursor,
    encode_job_cursor,
)

T0 = datetime(2026, 11, 20, 12, tzinfo=UTC)


def test_issued_cursors_still_decode() -> None:
    assert decode_job_cursor(encode_job_cursor(T0, 7)) == (T0, 7)
    assert decode_diff_cursor(encode_diff_cursor("hash_differs", 3)) == ("hash_differs", 3)
    assert decode_control_cursor(encode_control_cursor(9)) == 9


def test_a_cursor_of_another_list_is_refused() -> None:
    job = encode_job_cursor(T0, 7)
    diff = encode_diff_cursor("missing_left", 3)
    control = encode_control_cursor(9)
    with pytest.raises(InvalidCursorError):
        decode_control_cursor(job)
    with pytest.raises(InvalidCursorError):
        decode_control_cursor(diff)
    with pytest.raises(InvalidCursorError):
        decode_diff_cursor(control)
    with pytest.raises(InvalidCursorError):
        decode_diff_cursor(job)
    with pytest.raises(InvalidCursorError):
        decode_job_cursor(diff)
    with pytest.raises(InvalidCursorError):
        decode_job_cursor(control)


def test_extra_keys_are_refused() -> None:
    with pytest.raises(InvalidCursorError):
        decode_control_cursor(encode_cursor({"i": 1, "x": 2}))
    with pytest.raises(InvalidCursorError):
        decode_job_cursor(encode_cursor({"t": T0.isoformat(), "i": 1, "x": 2}))


def test_characters_outside_the_alphabet_are_not_silently_dropped() -> None:
    cursor = encode_control_cursor(9)
    for bad in ("!!!!" + cursor, cursor + "!!", cursor[:2] + "+/" + cursor[2:], cursor + "=="):
        with pytest.raises(InvalidCursorError):
            decode_control_cursor(bad)
