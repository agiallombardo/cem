import pytest
from pydantic import ValidationError

from cem.config import Settings, parse_api_keys


def test_parse_api_keys() -> None:
    keys = parse_api_keys(" dash:aaaaaaaaaaaaaaaa , form:bbbbbbbbbbbbbbbb:with:colons ,")
    assert keys == {"dash": "aaaaaaaaaaaaaaaa", "form": "bbbbbbbbbbbbbbbb:with:colons"}


def test_empty_api_keys_is_allowed_and_refuses_everything() -> None:
    assert parse_api_keys("") == {}


@pytest.mark.parametrize(
    "raw",
    ["nocolon", ":secretsecretsecret", "name:", "bad name:aaaaaaaaaaaaaaaa", "n:short",
     "a:aaaaaaaaaaaaaaaa,a:bbbbbbbbbbbbbbbb"],
)  # fmt: skip
def test_malformed_api_keys_fail(raw: str) -> None:
    with pytest.raises(ValueError, match="CEM_API_KEYS"):
        parse_api_keys(raw)


def test_settings_read_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CEM_API_KEYS", "dash:aaaaaaaaaaaaaaaa")
    monkeypatch.setenv("CEM_DB_POOL_SIZE", "11")
    monkeypatch.setenv("CEM_LOG_JSON", "false")
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.api_key_map == {"dash": "aaaaaaaaaaaaaaaa"}
    assert s.db_pool_size == 11
    assert s.log_json is False
    assert s.database_url.get_secret_value().startswith("postgresql+psycopg://")
    assert "cem:cem" not in repr(s)


def test_settings_reject_bad_keys_at_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CEM_API_KEYS", "oops")
    with pytest.raises(ValidationError):
        Settings(_env_file=None)  # type: ignore[call-arg]


def test_secret_is_not_in_repr() -> None:
    s = Settings(_env_file=None, api_keys="dash:aaaaaaaaaaaaaaaa")  # type: ignore[call-arg]
    assert "aaaaaaaaaaaaaaaa" not in repr(s)


# ---- scopes, placeholders, error hygiene ------------------------------------------------------


def test_scoped_api_keys_and_legacy_form() -> None:
    from cem.config import parse_api_key_entries

    keys = parse_api_key_entries(
        "ui:operate:aaaaaaaaaaaaaaaa,dash:read:bbbbbbbbbbbbbbbb,old:cccccccccccccccc"
    )
    assert (keys["ui"].scope, keys["ui"].legacy) == ("operate", False)
    assert (keys["dash"].scope, keys["dash"].secret) == ("read", "bbbbbbbbbbbbbbbb")
    assert (keys["old"].scope, keys["old"].legacy) == ("read", True)  # deprecated: read-only


def test_secret_may_contain_colons_with_a_scope() -> None:
    from cem.config import parse_api_key_entries

    k = parse_api_key_entries("a:operate:xxxxxxxx:yyyyyyyy")["a"]
    assert k.secret == "xxxxxxxx:yyyyyyyy"


@pytest.mark.parametrize(
    "raw", ["a:operate:", "a:operate:short", "a:read:aaaaaaaaaaaaaaaa,a:read:bbbbbbbbbbbbbbbb"]
)
def test_malformed_scoped_keys_fail(raw: str) -> None:
    with pytest.raises(ValueError, match="CEM_API_KEYS"):
        parse_api_key_entries_(raw)


def parse_api_key_entries_(raw: str) -> object:
    from cem.config import parse_api_key_entries

    return parse_api_key_entries(raw)


def test_placeholder_secrets_are_refused_outside_dev() -> None:
    raw = "dashboards:read:change-me-dashboards-key"
    Settings(_env_file=None, api_keys=raw)  # type: ignore[call-arg]  # dev: fine
    for env in ("prod", "staging", "test"):
        with pytest.raises(ValidationError) as info:
            Settings(_env_file=None, api_keys=raw, environment=env)  # type: ignore[call-arg]
        assert "change-me-dashboards-key" not in str(info.value)
        assert "dashboards" in str(info.value)  # the app name is fine to name


def test_env_example_placeholders_never_pass_in_prod() -> None:
    from pathlib import Path

    text = (Path(__file__).resolve().parents[2] / ".env.example").read_text()
    active = [ln for ln in text.splitlines() if ln.startswith("CEM_API_KEYS=")]
    assert active == []  # the placeholder line stays commented out
    commented = next(ln for ln in text.splitlines() if ln.startswith("# CEM_API_KEYS="))
    value = commented.removeprefix("# CEM_API_KEYS=")
    with pytest.raises(ValidationError):
        Settings(_env_file=None, api_keys=value, environment="prod")  # type: ignore[call-arg]


def test_validation_errors_never_print_input_values() -> None:
    from cem.config import describe_config_error

    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, api_keys="n:operate:TOPSECRETVALUE1", ingest_lease_s="oops")  # type: ignore[call-arg]
    assert "oops" not in str(info.value) and "TOPSECRET" not in str(info.value)
    lines = describe_config_error(info.value)
    assert any(line.startswith("CEM_INGEST_LEASE_S") for line in lines)
    assert all("oops" not in line for line in lines)
    errs = info.value.errors(include_input=False)
    assert all("input" not in e for e in errs)


def test_get_settings_or_exit_prints_names_not_values(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cem.config import get_settings, get_settings_or_exit

    get_settings.cache_clear()
    monkeypatch.setenv("CEM_INGEST_LEASE_S", "banana")
    monkeypatch.setenv("CEM_API_KEYS", "oops-no-secret-SENSITIVE")
    try:
        with pytest.raises(SystemExit) as info:
            get_settings_or_exit()
    finally:
        get_settings.cache_clear()
    assert info.value.code == 2
    err = capsys.readouterr().err
    assert "CEM_INGEST_LEASE_S" in err or "CEM_API_KEYS" in err
    assert "banana" not in err and "SENSITIVE" not in err


def test_pool_defaults_fit_three_worker_bundles() -> None:
    s = Settings(_env_file=None)  # type: ignore[call-arg]
    assert s.db_pool_size + s.db_max_overflow >= 3 * (s.ingest_bundle_max + 1) + 1


# ---- CEM_ENVIRONMENT is required ---------------------------------------------------------------


def test_environment_is_required_and_has_no_default(monkeypatch: pytest.MonkeyPatch) -> None:
    from cem.config import describe_config_error

    monkeypatch.delenv("CEM_ENVIRONMENT")
    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None)  # type: ignore[call-arg]
    assert describe_config_error(info.value) == ["CEM_ENVIRONMENT: Field required"]
    assert Settings(_env_file=None, environment="staging").environment == "staging"  # type: ignore[call-arg]


@pytest.mark.parametrize("blank", ["", "   ", "\t"])
def test_a_blank_environment_is_a_config_error(blank: str) -> None:
    from cem.config import describe_config_error

    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, environment=blank)  # type: ignore[call-arg]
    assert [m.split(":")[0] for m in describe_config_error(info.value)] == ["CEM_ENVIRONMENT"]


def test_environment_is_stripped() -> None:
    assert Settings(_env_file=None, environment="  prod \n").environment == "prod"  # type: ignore[call-arg]


def test_an_empty_environment_variable_is_exit_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cem.config import get_settings, get_settings_or_exit

    monkeypatch.setenv("CEM_ENVIRONMENT", "")
    get_settings.cache_clear()
    try:
        with pytest.raises(SystemExit) as info:
            get_settings_or_exit()
    finally:
        get_settings.cache_clear()
    assert info.value.code == 2
    assert "CEM_ENVIRONMENT" in capsys.readouterr().err


def test_startup_without_environment_is_exit_2_naming_the_setting(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cem.config import get_settings, get_settings_or_exit

    monkeypatch.delenv("CEM_ENVIRONMENT")
    get_settings.cache_clear()
    try:
        with pytest.raises(SystemExit) as info:
            get_settings_or_exit()
    finally:
        get_settings.cache_clear()
    assert info.value.code == 2
    assert "CEM_ENVIRONMENT" in capsys.readouterr().err


def test_env_example_sets_the_environment() -> None:
    from pathlib import Path

    text = (Path(__file__).resolve().parents[2] / ".env.example").read_text()
    assert "CEM_ENVIRONMENT=dev" in text.splitlines()
    assert "no default" in text.lower()
