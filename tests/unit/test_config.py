import pytest
from pydantic import ValidationError

from cem.config import Settings, parse_api_keys

#: A database URL that passes the non-dev TLS rule (the default URL and plain URLs do not).
TLS_URL = (
    "postgresql+psycopg://cem:pw@db.example.com:6432/cem?sslmode=verify-full&sslrootcert=system"
)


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
            Settings(_env_file=None, api_keys=raw, environment=env, database_url=TLS_URL)  # type: ignore[call-arg]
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
        Settings(_env_file=None, api_keys=value, environment="prod", database_url=TLS_URL)  # type: ignore[call-arg]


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
    assert (
        Settings(_env_file=None, environment="staging", database_url=TLS_URL).environment
        == "staging"
    )  # type: ignore[call-arg]


@pytest.mark.parametrize("blank", ["", "   ", "\t"])
def test_a_blank_environment_is_a_config_error(blank: str) -> None:
    from cem.config import describe_config_error

    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, environment=blank)  # type: ignore[call-arg]
    assert [m.split(":")[0] for m in describe_config_error(info.value)] == ["CEM_ENVIRONMENT"]


def test_environment_is_stripped() -> None:
    s = Settings(_env_file=None, environment="  prod \n", database_url=TLS_URL)  # type: ignore[call-arg]
    assert s.environment == "prod"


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


# ---- database URL: validity and TLS (G5, G6) ---------------------------------------------------

CANARY = "CANARYpw9Zq"
# Password "p@ss:<canary>" left unescaped: make_url fails quoting "<canary>@host:5432".
MALFORMED_URL = f"postgresql+psycopg://cem:p@ss:{CANARY}@host:5432/cem"


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_a_malformed_database_url_is_refused_without_quoting_it(env: str) -> None:
    from cem.config import describe_config_error

    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, environment=env, database_url=MALFORMED_URL)  # type: ignore[call-arg]
    assert CANARY not in str(info.value)
    assert CANARY not in repr(info.value)
    (line,) = describe_config_error(info.value)
    assert line.startswith("CEM_DATABASE_URL: must be a URL like")
    assert "percent-encode" in line
    assert line.count("CEM_DATABASE_URL") == 1
    assert info.value.__cause__ is None


def test_a_malformed_database_url_is_exit_2_without_the_value(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from cem.config import get_settings, get_settings_or_exit

    monkeypatch.setenv("CEM_DATABASE_URL", MALFORMED_URL)
    get_settings.cache_clear()
    try:
        with pytest.raises(SystemExit) as info:
            get_settings_or_exit()
    finally:
        get_settings.cache_clear()
    out = capsys.readouterr()
    assert info.value.code == 2
    assert "CEM_DATABASE_URL" in out.err
    assert CANARY not in out.err + out.out


def test_dev_keeps_the_default_url_and_plain_urls() -> None:
    assert Settings(_env_file=None, environment="dev").database_url  # type: ignore[call-arg]
    plain = "postgresql+psycopg://cem:pw@db.example.com/cem"
    assert Settings(_env_file=None, environment="dev", database_url=plain)  # type: ignore[call-arg]


def test_non_dev_refuses_the_default_url() -> None:
    with pytest.raises(ValidationError, match="built-in development default"):
        Settings(_env_file=None, environment="prod")  # type: ignore[call-arg]


@pytest.mark.parametrize(
    "query",
    ["", "?sslmode=prefer", "?sslmode=require", "?sslmode=disable", "?sslmode=verify-fullx"],
)
def test_non_dev_refuses_a_url_without_a_verifying_sslmode(query: str) -> None:
    url = f"postgresql+psycopg://cem:pw@db.example.com:6432/cem{query}"
    with pytest.raises(ValidationError, match="sslmode=verify-full") as info:
        Settings(_env_file=None, environment="staging", database_url=url)  # type: ignore[call-arg]
    assert "db.example.com" not in str(info.value)


@pytest.mark.parametrize("mode", ["verify-full", "verify-ca"])
def test_non_dev_accepts_verifying_sslmodes(mode: str) -> None:
    url = f"postgresql+psycopg://cem:pw@db.example.com/cem?sslmode={mode}&sslrootcert=/etc/ca.pem"
    s = Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]
    assert s.database_url.get_secret_value() == url


def test_non_dev_requires_a_root_certificate(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PGSSLROOTCERT", raising=False)
    url = "postgresql+psycopg://cem:pw@db.example.com/cem?sslmode=verify-full"
    with pytest.raises(ValidationError, match="sslrootcert") as info:
        Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]
    assert "does not use the system store by default" in str(info.value)
    with pytest.raises(ValidationError, match="sslrootcert"):
        Settings(_env_file=None, environment="prod", database_url=url + "&sslrootcert=")  # type: ignore[call-arg]
    # PGSSLROOTCERT in the environment supplies it, as it does for libpq.
    monkeypatch.setenv("PGSSLROOTCERT", "/etc/ca.pem")
    assert Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]
    # dev needs none.
    monkeypatch.delenv("PGSSLROOTCERT")
    assert Settings(_env_file=None, environment="dev", database_url=url)  # type: ignore[call-arg]


def test_verify_ca_with_the_system_store_is_refused() -> None:
    base = "postgresql+psycopg://cem:pw@db.example.com/cem?sslrootcert=system&sslmode="
    with pytest.raises(ValidationError, match="verify-full"):
        Settings(_env_file=None, environment="prod", database_url=base + "verify-ca")  # type: ignore[call-arg]
    assert Settings(_env_file=None, environment="prod", database_url=base + "verify-full")  # type: ignore[call-arg]


@pytest.mark.parametrize(
    ("url", "text"),
    [
        ("postgres://u:PWCANARY@db.example.com/cem", "postgresql+psycopg driver"),
        ("mysql://u:PWCANARY@db.example.com/cem", "postgresql+psycopg driver"),
        ("sqlite:///PWCANARY.db", "postgresql+psycopg driver"),
        ("postgresql+asyncpg://u:PWCANARY@db.example.com/cem", "postgresql+psycopg driver"),
        ("postgresql://u:PWCANARY@db.example.com/cem", "postgresql+psycopg driver"),
        ("postgresql+psycopg://u:PWCANARY@/cem", "must name a database host"),
        ("postgresql+psycopg:///cem?host=/var/run/PWCANARY&host=/tmp", "repeat"),
        ("postgresql+psycopg://u:p@ss-PWCANARY@db.example.com/cem", "must be a URL like"),
        ("postgresql+psycopg://u:ab@PWCANARY@db.example.com/cem", "must be a URL like"),
        ("postgresql+psycopg://u:pw@db.example.com/ce@PWCANARY", "must be a URL like"),
    ],
)
@pytest.mark.parametrize("env", ["dev", "prod"])
def test_a_wrong_database_url_is_refused_with_a_fixed_message(
    url: str, text: str, env: str
) -> None:
    from cem.config import describe_config_error

    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, environment=env, database_url=url)  # type: ignore[call-arg]
    (line,) = describe_config_error(info.value)
    assert line.startswith("CEM_DATABASE_URL: must ")
    assert text in line
    for fragment in ("PWCANARY", "db.example.com", "u:", "/cem"):
        assert fragment not in line + str(info.value) + repr(info.value)


def test_a_unix_socket_url_with_a_host_parameter_is_accepted() -> None:
    url = "postgresql+psycopg://cem@/cem?host=/var/run/postgresql"
    assert Settings(_env_file=None, environment="dev", database_url=url)  # type: ignore[call-arg]


def test_a_repeated_sslmode_is_refused() -> None:
    url = f"{TLS_URL}&sslmode=disable"
    with pytest.raises(ValidationError, match="must not repeat a query parameter"):
        Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]


# ---- API keys: duplicates, non-ASCII, scope typos ----------------------------------------------


def test_two_apps_with_the_same_secret_are_refused_without_the_secret() -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match="same secret") as info:
        parse_api_key_entries("a:read:SHAREDSECRET-0123456,b:operate:SHAREDSECRET-0123456")
    assert "SHAREDSECRET" not in str(info.value)
    assert "'a'" in str(info.value) and "'b'" in str(info.value)


def test_a_non_ascii_secret_is_refused_without_the_secret() -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match="ASCII") as info:
        parse_api_key_entries("a:read:caf\u00e9-secret-0123456789")
    assert "caf" not in str(info.value)


@pytest.mark.parametrize("raw", ["a:operat:SECRETVALUE0123456789", "a:Read:SECRETVALUE0123456789"])
def test_a_scope_typo_is_not_a_silent_read_only_key(raw: str) -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match="unknown scope") as info:
        parse_api_key_entries(raw)
    assert "SECRETVALUE" not in str(info.value)


def test_a_legacy_secret_with_a_long_first_segment_stays_valid() -> None:
    from cem.config import parse_api_key_entries

    assert parse_api_key_entries("a:aaaaaaaaaaaaaaaa:rest")["a"].legacy
