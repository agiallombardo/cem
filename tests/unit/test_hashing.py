from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from cem.ingestion.hashing import NaiveDatetimeError, canonical_json, hash_json, payload_hash


def test_canonical_json_sorts_keys_and_is_compact() -> None:
    assert canonical_json({"b": 1, "a": [1, 2]}) == '{"a":[1,2],"b":1}'


def test_known_vector() -> None:
    # sha256 of '{"a":[1,2],"b":1}', computed independently
    assert payload_hash({"b": 1, "a": [1, 2]}).hex() == (
        "94a786c3662bc7beeb598efa7d8cb58d7bea25d6c275ea9785a0230ff1f8c2ba"
    )


def test_key_order_does_not_change_hash_including_nested() -> None:
    a = {"x": {"p": 1, "q": 2}, "y": [{"m": 1, "n": 2}]}
    b = {"y": [{"n": 2, "m": 1}], "x": {"q": 2, "p": 1}}
    assert payload_hash(a) == payload_hash(b)


def test_different_payload_different_hash() -> None:
    assert payload_hash({"a": 1}) != payload_hash({"a": 2})


def test_same_instant_in_two_zones_hashes_equal() -> None:
    utc = datetime(2026, 11, 27, 10, 0, tzinfo=UTC)
    est = utc.astimezone(timezone(timedelta(hours=-5)))
    assert payload_hash({"t": utc}) == payload_hash({"t": est})


def test_datetime_and_date_serialize() -> None:
    out = canonical_json({"t": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), "d": date(2026, 1, 2)})
    assert out == '{"d":"2026-01-02","t":"2026-01-02T03:04:05+00:00"}'


def test_naive_datetime_is_refused() -> None:
    with pytest.raises(NaiveDatetimeError):
        payload_hash({"t": datetime(2026, 1, 2, 3, 4, 5)})


def test_nan_is_refused() -> None:
    with pytest.raises(ValueError, match="Out of range"):
        canonical_json({"x": float("nan")})


@pytest.mark.parametrize("value", [{1, 2}, frozenset({1}), b"bytes", object(), 1 + 2j, range(3)])
def test_unknown_types_are_refused_not_stringified(value: object) -> None:
    with pytest.raises(TypeError, match="unsupported type in payload"):
        canonical_json({"v": value})
    with pytest.raises(TypeError):
        canonical_json({"nested": [{"deep": value}]})


def test_the_refusal_names_the_type_and_never_the_value() -> None:
    class Secret:
        def __repr__(self) -> str:
            return "SECRET-REPR"

    with pytest.raises(TypeError) as err:
        canonical_json({"v": Secret()})
    assert "Secret" in str(err.value) and "SECRET-REPR" not in str(err.value)


def test_a_dict_key_of_an_unsupported_type_is_refused() -> None:
    with pytest.raises(TypeError):
        canonical_json({(1, 2): "x"})  # type: ignore[dict-item]


def test_decimal_is_a_normalised_string() -> None:
    assert canonical_json({"d": Decimal("1.50")}) == '{"d":"1.5"}'
    assert payload_hash({"d": Decimal("1.50")}) == payload_hash({"d": Decimal("1.5")})
    assert canonical_json({"d": Decimal("1E+3")}) == '{"d":"1000"}'
    assert canonical_json({"d": Decimal("-0.00")}) == '{"d":"0"}'
    assert canonical_json({"d": Decimal("0.000001")}) == '{"d":"0.000001"}'
    # a Decimal is not the same value as the int or float: one representation per field
    assert payload_hash({"d": Decimal("1")}) != payload_hash({"d": 1})


@pytest.mark.parametrize("value", [Decimal("NaN"), Decimal("Infinity"), Decimal("-Infinity")])
def test_non_finite_decimal_is_refused(value: Decimal) -> None:
    with pytest.raises(ValueError, match="non-finite"):
        canonical_json({"d": value})


def test_decimal_with_over_1000_fractional_digits_is_refused_and_the_text_stays_short() -> None:
    longest = Decimal("1" * 1001 + "." + "1" * 1000)  # the largest accepted: 1001 + 1000 digits
    assert len(canonical_json({"d": longest})) < 2100
    with pytest.raises(ValueError, match="out of range"):
        canonical_json({"d": Decimal("0." + "0" * 1000 + "1")})  # 1001 fractional digits


def test_uuid_is_its_hyphenated_string() -> None:
    u = UUID("12345678-1234-5678-1234-567812345678")
    assert canonical_json({"u": u}) == '{"u":"12345678-1234-5678-1234-567812345678"}'


def test_deeply_nested_payload_is_a_value_error_not_a_crash() -> None:
    nested: dict[str, object] = {}
    node = nested
    for _ in range(200_000):
        child: dict[str, object] = {}
        node["a"] = child
        node = child
    with pytest.raises(ValueError, match="nested too deeply"):
        canonical_json(nested)


def test_hash_from_built_json_equals_payload_hash() -> None:
    payload = {"b": 1, "a": [datetime(2026, 1, 1, tzinfo=UTC)]}
    assert hash_json(canonical_json(payload)) == payload_hash(payload)


# ---- context-free Decimal text and out-of-range values (G9, G10) -------------------------------


def _old_text(value: Decimal) -> str:
    """The text the hash used before: normalize() under the default 28-digit context."""
    return "0" if value == 0 else format(value.normalize(), "f")


@pytest.mark.parametrize(
    "text",
    ["1", "1.5", "1.50", "100", "1E+3", "1E+2", "-1.0", "0.1", "0.000001", "-12.3400", "5E-7",
     "123456789012345678901234567.8", "9999999999999999999999999999", "0.0000000000000000000000000001",
     "10", "1000000", "-0.5", "3.14159265358979323846264338"],
)  # fmt: skip
def test_decimal_text_keeps_the_bytes_of_every_value_the_old_form_handled(text: str) -> None:
    value = Decimal(text)
    assert canonical_json({"d": value}) == '{"d":"' + _old_text(value) + '"}'


def test_decimals_that_differ_beyond_28_digits_hash_differently() -> None:
    a = Decimal("1234567890123456789012345678.9")  # 29 digits
    b = Decimal("1234567890123456789012345678.1")
    assert payload_hash({"d": a}) != payload_hash({"d": b})
    assert canonical_json({"d": a}) == '{"d":"1234567890123456789012345678.9"}'


def test_decimal_text_does_not_depend_on_the_ambient_context() -> None:
    import decimal

    value = Decimal("1234567890123456789012345678.9")
    expected = canonical_json({"d": value})
    ctx = decimal.getcontext()
    saved = ctx.prec
    try:
        ctx.prec = 5
        assert canonical_json({"d": value}) == expected
        ctx.prec = 100
        assert canonical_json({"d": value}) == expected
    finally:
        ctx.prec = saved


@pytest.mark.parametrize("text", ["1E+1000000", "1E-1000000", "-5E+1001", "2E+99999999"])
def test_a_huge_decimal_exponent_is_a_value_error(text: str) -> None:
    with pytest.raises(ValueError, match="out of range") as err:
        canonical_json({"d": Decimal(text)})
    assert text not in str(err.value)


def test_the_decimal_exponent_bound_is_inclusive() -> None:
    assert len(canonical_json({"d": Decimal("1E+1000")})) == 1001 + len('{"d":""}')
    assert canonical_json({"d": Decimal("0E+1000000")}) == '{"d":"0"}'


def test_a_datetime_that_overflows_in_utc_is_a_value_error() -> None:
    sentinel = datetime(9999, 12, 31, 23, 59, 59, tzinfo=timezone(timedelta(hours=-5)))
    with pytest.raises(ValueError, match="out of range"):
        canonical_json({"t": sentinel})


# ---- non-str dict keys --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("key", "name"),
    [(1, "int"), (True, "bool"), (None, "NoneType"), (1.5, "float")],
)
def test_a_non_str_dict_key_is_refused_at_any_depth(key: object, name: str) -> None:
    # json would write 1 / True / None / 1.5 as "1" / "true" / "null" / "1.5", so {1: x} and
    # {"1": x} would hash the same although they are different payloads.
    message = f"unsupported type in payload: dict key {name}"
    for payload in (
        {key: "v"},
        {"a": {"b": {key: 1}}},
        {"a": [{"ok": 1}, {key: 1}]},
        {"a": ({"x": [({key: 1},)]},)},
    ):
        with pytest.raises(TypeError) as err:
            canonical_json(payload)  # type: ignore[arg-type]
        assert str(err.value) == message


def test_the_key_refusal_is_value_free() -> None:
    with pytest.raises(TypeError) as err:
        canonical_json({"outer": {12345678: "v"}})
    assert "12345678" not in str(err.value) and "outer" not in str(err.value)


def test_str_keys_and_shared_substructure_are_still_fine() -> None:
    shared = {"k": [1, 2]}
    assert canonical_json({"a": shared, "b": shared, "c": [shared]}) == (
        '{"a":{"k":[1,2]},"b":{"k":[1,2]},"c":[{"k":[1,2]}]}'
    )

    class Name(str):
        pass

    assert canonical_json({Name("n"): 1}) == '{"n":1}'


def test_the_key_walk_survives_deep_nesting_and_cycles() -> None:
    nested: dict[str, object] = {}
    node = nested
    for _ in range(200_000):
        child: dict[str, object] = {}
        node["a"] = child
        node = child
    with pytest.raises(ValueError, match="nested too deeply"):
        canonical_json(nested)
    cyclic: dict[str, object] = {"a": []}
    cyclic["a"].append(cyclic)  # type: ignore[attr-defined]
    with pytest.raises(ValueError, match=r"[Cc]ircular"):
        canonical_json(cyclic)
    loop: list[object] = []
    loop.append(loop)
    with pytest.raises(ValueError, match=r"[Cc]ircular"):
        canonical_json({"a": loop})


def test_top_level_scalars_and_containers_behave_as_before() -> None:
    assert canonical_json(5) == "5"  # type: ignore[arg-type]
    assert canonical_json("s") == '"s"'  # type: ignore[arg-type]
    assert canonical_json(None) == "null"  # type: ignore[arg-type]
    assert canonical_json([1, {"a": [2]}]) == '[1,{"a":[2]}]'  # type: ignore[arg-type]
    assert canonical_json({"a": [[], {}, (1, 2)]}) == '{"a":[[],{},[1,2]]}'


def test_mixed_and_unserialisable_keys_are_a_value_free_type_error() -> None:
    # json itself refuses these (sorting int against str, bytes keys): type names only
    payloads = (
        {1: "SECRET", "SECRET": 2},
        {b"SECRET": "SECRET"},
        {"SECRET": {(1, "SECRET"): "x"}},
        {"SECRET": 1, 2: "SECRET"},
    )
    for payload in payloads:
        with pytest.raises(TypeError) as err:
            canonical_json(payload)  # type: ignore[arg-type]
        assert "SECRET" not in str(err.value), payload
