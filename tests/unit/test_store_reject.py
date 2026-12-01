"""Pure parts of ``LandingStore.reject``: which errors a payload may cause, which merge."""

from __future__ import annotations

from types import SimpleNamespace

from sqlalchemy.exc import DataError, IntegrityError, OperationalError

from cem.ingestion import store as store_module


def _db_error(state: str, cls: type = OperationalError, constraint: str | None = None) -> Exception:
    orig = SimpleNamespace(sqlstate=state, diag=SimpleNamespace(constraint_name=constraint))
    return cls("stmt", {}, orig)  # type: ignore[arg-type,call-arg]


def test_only_errors_raised_for_a_payload_value_are_payload_errors() -> None:
    assert store_module._is_payload_error(_db_error("22P05", DataError))
    assert store_module._is_payload_error(UnicodeEncodeError("utf-8", "x", 0, 1, "surrogate"))
    assert store_module._is_payload_error(_db_error("54001"))  # JSON nested beyond the stack depth
    for state in ("23505", "23503", "40P01", "42P10", "P0001"):
        assert not store_module._is_payload_error(_db_error(state, IntegrityError))


def test_an_open_key_violation_is_recognised_by_the_constraint_it_names() -> None:
    named = _db_error("23505", IntegrityError, "rejected_row_open_key_idx")
    pkey = _db_error("23505", IntegrityError, "rejected_row_pkey")
    assert store_module._is_open_key_violation(named)
    assert not store_module._is_open_key_violation(pkey)
    assert not store_module._is_open_key_violation(_db_error("40P01"))


def test_only_usable_payload_text_is_sent() -> None:
    usable = store_module._usable_payload
    assert usable('{"v": 1}') == '{"v": 1}'
    assert usable(None) is None
    assert usable("null") is None and usable(" null\n") is None  # JSON null is no payload
    assert usable('{"v": "a\x00"}') is None  # a text column cannot carry a NUL
    assert usable('{"v": "' + chr(0xD800) + '"}') is None  # nor a lone surrogate
    assert usable('"null"') == '"null"'  # the JSON string "null" is a payload
