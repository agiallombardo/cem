from typing import Any

import pytest

from cem.ingestion.extract import REJECT_COLUMN, SALESFORCE_ACCOUNT, FeedConfig
from cem.ingestion.extract.transform import (
    MISSING_KEY_REASON,
    REJECT_REASON,
    sf_id_15_to_18,
    strip,
    to_row,
    to_utc,
)


def make_cfg(**kw: Any) -> FeedConfig:
    base: dict[str, Any] = dict(
        source="sfdc",
        entity="account",
        key_field="Id",
        updated_at_field="LastModifiedDate",
        allow=("Id", "Name", "LastModifiedDate"),
        column_types={},
        sf_id_fields=(),
        local_time_fields={},
    )
    base.update(kw)
    return FeedConfig(**base)


def test_sf_id_all_lowercase_checksum_is_aaa():
    assert sf_id_15_to_18("001000000000001") == "001000000000001AAA"


def test_sf_id_mixed_case_hand_computed():
    # chunk 3 "AbCdE": upper at bits 0,2,4 -> 1+4+16=21 -> 'V'
    assert sf_id_15_to_18("0015000000AbCdE") == "0015000000AbCdEAAV"


def test_sf_id_18_passthrough_and_same_key():
    id18 = "0015000000AbCdEAAV"
    assert sf_id_15_to_18(id18) == id18
    assert sf_id_15_to_18("0015000000AbCdE") == sf_id_15_to_18(id18)


@pytest.mark.parametrize("bad", ["", "abc", "0" * 14, "0" * 16, "0" * 19])
def test_sf_id_bad_length(bad):
    with pytest.raises(ValueError):
        sf_id_15_to_18(bad)


def test_to_utc_pacific_summer_and_winter():
    assert to_utc("2026-07-01T08:00:00", "America/Los_Angeles") == "2026-07-01T15:00:00+00:00"
    assert to_utc("2026-01-01T08:00:00", "America/Los_Angeles") == "2026-01-01T16:00:00+00:00"


def test_to_utc_aware_input_ignores_zone():
    assert to_utc("2026-07-01T08:00:00Z", "America/Los_Angeles") == "2026-07-01T08:00:00+00:00"
    assert to_utc("2026-07-01T08:00:00-05:00", "America/Los_Angeles") == "2026-07-01T13:00:00+00:00"


def test_to_utc_ambiguous_uses_fold_zero():
    # 2026-11-01 01:30 occurs twice in Pacific; fold=0 = first (PDT, UTC-7)
    assert to_utc("2026-11-01T01:30:00", "America/Los_Angeles") == "2026-11-01T08:30:00+00:00"


def test_to_utc_nonexistent_uses_fold_zero():
    # 2026-03-08 02:30 does not exist in Pacific; fold=0 reads it with the pre-gap offset (PST, UTC-8)
    assert to_utc("2026-03-08T02:30:00", "America/Los_Angeles") == "2026-03-08T10:30:00+00:00"


def test_strip_drops_non_allowlisted():
    rec = {
        "Id": "001000000000001",
        "Name": "Acme",
        "LastModifiedDate": "x",
        "Description": "secret",
        "ContactEmail": "a@b.c",
    }
    out = strip(rec, make_cfg())
    assert set(out) == {"Id", "Name", "LastModifiedDate"}


def test_strip_converts_sf_id_and_local_time():
    cfg = make_cfg(
        allow=("Id", "Name", "LastModifiedDate", "Opened"),
        sf_id_fields=("Id",),
        local_time_fields={"Opened": "America/Los_Angeles"},
    )
    rec = {
        "Id": "001000000000001",
        "Name": "n",
        "LastModifiedDate": "t",
        "Opened": "2026-07-01T08:00:00",
        "Description": "d",
    }
    out = strip(rec, cfg)
    assert out["Id"] == "001000000000001AAA"
    assert out["Opened"] == "2026-07-01T15:00:00+00:00"
    assert "Description" not in out


def test_strip_skips_missing_and_none_values():
    cfg = make_cfg(sf_id_fields=("Id",), allow=("Id", "Name", "LastModifiedDate"))
    out = strip({"Id": None, "Name": "n"}, cfg)
    assert out == {"Id": None, "Name": "n"}


def test_strip_rejects_nested_dict_value_without_leaking_value():
    rec = {"Id": "i", "Name": {"Email": "secret@x.com"}, "LastModifiedDate": "t"}
    with pytest.raises(ValueError, match="Name") as ei:
        strip(rec, make_cfg())
    assert "secret@x.com" not in str(ei.value)


def test_strip_rejects_list_value():
    rec = {"Id": "i", "Name": ["a"], "LastModifiedDate": "t"}
    with pytest.raises(ValueError, match="Name"):
        strip(rec, make_cfg())


def test_strip_allows_scalars():
    rec = {"Id": "i", "Name": 3.5, "LastModifiedDate": True}
    assert strip(rec, make_cfg()) == rec


def test_sf_id_18_lowercased_is_canonicalized():
    assert sf_id_15_to_18("0015000000abcdeaav") == "0015000000AbCdEAAV"


def test_sf_id_18_all_forms_same_key():
    assert (
        sf_id_15_to_18("0015000000abcdeaav")
        == sf_id_15_to_18("0015000000AbCdE")
        == sf_id_15_to_18("0015000000AbCdEAAV")
    )


@pytest.mark.parametrize(
    "bad",
    [
        "0015000000AbCdEAA!",  # suffix not in alphabet
        "0015000000AbCdEAA9",  # suffix char outside alphabet
        "0015000000AbCdEBAA",  # chunk1 bit0 set but char 0 of chunk1 is a digit
        "0015000000AbCd-AAV",  # non-alphanumeric body
        "0015000000 bCdEAAV",
    ],
)
def test_sf_id_18_inconsistent_or_bad_chars(bad):
    with pytest.raises(ValueError):
        sf_id_15_to_18(bad)


def test_sf_id_15_non_alphanumeric():
    with pytest.raises(ValueError):
        sf_id_15_to_18("00150000-0AbCdE")


def test_sf_id_18_mixed_case_contradicting_suffix_rejected():
    # body ABCDE is a distinct real ID (...AA5); must not be re-cased onto another record
    with pytest.raises(ValueError):
        sf_id_15_to_18("0015000000ABCDEAAV")


def test_sf_id_18_mixed_case_body_wrong_case_rejected():
    with pytest.raises(ValueError):
        sf_id_15_to_18("0015000000aBCdEAAV")


def test_sf_id_18_all_uppercase_letters_consistent_accepted():
    assert sf_id_15_to_18("0015000000ABCDEAA5") == "0015000000ABCDEAA5"


def test_sf_id_18_all_lowercase_letters_accepted_with_lower_suffix():
    assert sf_id_15_to_18("0015000000abcdeaav") == "0015000000AbCdEAAV"
    assert sf_id_15_to_18("0015000000abcdeAAV") == "0015000000AbCdEAAV"


def account(**kw: Any) -> dict[str, Any]:
    base = {
        "source_key": "001000000000001",
        "source_name": "Acme",
        "source_parent_key": None,
        "source_updated_at": "2026-12-01T10:00:00.000+0000",
    }
    return {**base, **kw}


@pytest.mark.parametrize(
    "bad",
    [
        {"source_parent_key": "secret-value"},
        {"source_parent_key": 12345},
        {"source_updated_at": "secret-value"},
        {"source_updated_at": 12345},
        {"source_updated_at": "9999-12-31T23:59:59-05:00"},
        {"source_name": {"secret": "secret-value"}},
    ],
)
def test_to_row_rejects_one_bad_row_without_values_and_keeps_a_valid_key(bad):
    row = to_row(account(**bad), SALESFORCE_ACCOUNT)
    assert row == {"source_key": "001000000000001AAA", REJECT_COLUMN: REJECT_REASON}
    assert "secret" not in REJECT_REASON


@pytest.mark.parametrize("key", [None, "", "secret-value", 7, {"a": 1}, ["x"]])
def test_to_row_drops_an_invalid_key(key):
    row = to_row(account(source_key=key, source_updated_at="nope"), SALESFORCE_ACCOUNT)
    assert row == {"source_key": None, REJECT_COLUMN: REJECT_REASON}


def test_to_row_good_row_is_stripped_and_not_marked():
    row = to_row(account(Description="free text"), SALESFORCE_ACCOUNT)
    assert set(row) == set(SALESFORCE_ACCOUNT.allow)
    assert row["source_key"] == "001000000000001AAA"


@pytest.mark.parametrize(
    "call",
    [
        lambda: sf_id_15_to_18("secret-value"),
        lambda: sf_id_15_to_18("secretvalue-123"),
        lambda: to_utc("secret-value", "UTC"),
    ],
)
def test_errors_never_quote_the_value(call):
    with pytest.raises(ValueError) as e:
        call()
    assert "secret" not in str(e.value)
    assert e.value.__suppress_context__ or e.value.__context__ is None


def test_to_row_rejects_a_missing_or_none_key():
    missing = account()
    del missing["source_key"]
    for record in (missing, account(source_key=None)):
        row = to_row(record, SALESFORCE_ACCOUNT)
        assert row == {"source_key": None, REJECT_COLUMN: MISSING_KEY_REASON}


@pytest.mark.parametrize("field", ["source", "entity"])
@pytest.mark.parametrize(
    "name", ["", "Account", "lineItem", "a__b", "a_", "_a", "1a", "a-b", "a b"]
)
def test_feed_config_refuses_names_dlt_would_rename(field, name):
    with pytest.raises(ValueError, match=field):
        make_cfg(**{field: name})


@pytest.mark.parametrize("name", ["account", "line_item", "a1", "s3_file", "roundtrip_1a2b3c4d"])
def test_accepted_names_are_the_table_names_dlt_writes(name):
    from dlt.common.normalizers.naming.snake_case import NamingConvention

    make_cfg(source=name, entity=name)
    table = f"{name}_{name}"
    assert NamingConvention().normalize_table_identifier(table) == table


@pytest.mark.parametrize("bad", ["a\x00b", "a\ud800b"], ids=["nul", "lone_surrogate"])
@pytest.mark.parametrize("field", SALESFORCE_ACCOUNT.allow)
def test_to_row_rejects_a_string_no_destination_can_store(field, bad):
    good = {
        "source_key": "001000000000001",
        "source_name": "n",
        "source_parent_key": None,
        "source_updated_at": "2026-12-01T10:00:00Z",
    }
    cfg = SALESFORCE_ACCOUNT
    row = to_row({**good, field: bad}, cfg)
    assert row[REJECT_COLUMN] == REJECT_REASON
    assert set(row) == {cfg.key_field, REJECT_COLUMN}
    assert row[cfg.key_field] == (None if field == cfg.key_field else "001000000000001AAA")


@pytest.mark.parametrize("bad", ["k\x00", "k\udfff"], ids=["nul", "lone_surrogate"])
def test_to_row_drops_an_unstorable_key_without_id_conversion(bad):
    cfg = make_cfg()
    assert to_row({"Id": bad}, cfg) == {"Id": None, REJECT_COLUMN: REJECT_REASON}


def test_reject_reason_names_every_checked_kind() -> None:
    for kind in ("id", "timestamp", "date", "boolean", "number", "nested"):
        assert kind in REJECT_REASON
