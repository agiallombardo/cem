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
        assert "dashboards" not in str(info.value)  # entries are named by position, not name
        assert "entry 1" in str(info.value)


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


def test_the_tls_messages_lead_with_a_ca_file_path_and_system_is_the_exception() -> None:
    url = "postgresql+psycopg://cem:pw@db.example.com/cem"
    with pytest.raises(ValidationError) as no_mode:
        Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]
    with pytest.raises(ValidationError) as no_root:
        Settings(_env_file=None, environment="prod", database_url=url + "?sslmode=verify-full")  # type: ignore[call-arg]
    for info in (no_mode, no_root):
        text = str(info.value)
        assert "sslrootcert=<CA file path>" in text and "sslmode=verify-full" in text
        assert "verify-full only" in text and "SSL_CERT_FILE" in text
        assert text.index("<CA file path>") < text.index("system is for")


@pytest.mark.parametrize("blank", ["%20", "", "+", "%09"])
def test_a_blank_sslrootcert_is_refused_and_pgsslrootcert_only_fills_an_absent_one(
    monkeypatch: pytest.MonkeyPatch, blank: str
) -> None:
    monkeypatch.setenv("PGSSLROOTCERT", "/etc/ca.pem")
    base = "postgresql+psycopg://cem:pw@db.example.com/cem?sslmode=verify-full"
    assert Settings(_env_file=None, environment="prod", database_url=base)  # type: ignore[call-arg]  # absent
    with pytest.raises(ValidationError, match="sslrootcert must not be empty"):
        Settings(_env_file=None, environment="prod", database_url=f"{base}&sslrootcert={blank}")  # type: ignore[call-arg]


def test_a_comma_multi_host_url_is_accepted() -> None:
    url = "postgresql+psycopg://cem:pw@/cem?host=h1,h2&port=5432,5433"
    assert Settings(_env_file=None, environment="dev", database_url=url)  # type: ignore[call-arg]


def test_a_percent_encoded_at_in_a_query_value_is_fine() -> None:
    url = f"{TLS_URL.split('&sslrootcert')[0]}&sslrootcert=/etc/a%40b/ca.pem"
    assert Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://u:p@PWCANARY?w@h/db",
        "postgresql+psycopg://u:p@PWCANARY/w?x@h/db",
        "postgresql+psycopg://u:p@PWCANARY?x=1@h/d",
        "postgresql+psycopg://u:p@PWCANARY/?x@h/d&sslmode=verify-full&sslrootcert=system",
        "postgresql+psycopg://u:pw@h/d?host=PWCANARY@h",
        "postgresql+psycopg://u:p@PWCANARY?w@h/db?a=1&sslmode=verify-full&sslrootcert=system",
        "postgresql+psycopg://u:pw@h/d?a=b?PWCANARY",
        "postgresql+psycopg://u:pw@h/d?sslrootcert=&sslrootcert=/x&a=PWCANARY",
    ],
)
@pytest.mark.parametrize("env", ["dev", "prod"])
def test_a_password_fragment_in_the_query_string_is_refused_without_quoting_it(
    url: str, env: str
) -> None:
    from cem.config import describe_config_error

    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, environment=env, database_url=url)  # type: ignore[call-arg]
    (line,) = describe_config_error(info.value)
    assert line.startswith("CEM_DATABASE_URL: must ")
    for fragment in ("PWCANARY", "u:p", "w@h"):
        assert fragment not in line + str(info.value) + repr(info.value)


def test_verify_ca_with_the_system_store_is_refused_too() -> None:
    base = "postgresql+psycopg://cem:pw@db.example.com/cem?sslrootcert=system&sslmode="
    with pytest.raises(ValidationError, match="verify-full") as info:
        Settings(_env_file=None, environment="prod", database_url=base + "verify-ca")  # type: ignore[call-arg]
    assert "use sslrootcert=<CA file path> with verify-ca" in str(info.value)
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


# ---- database URL: whitespace, control characters, unread tails --------------------------------

_SSL = "sslmode=verify-full&sslrootcert=/ca.pem"


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+psycopg://u:SECRETPW@h/db?sslmode=verify-full\n&sslrootcert=/ca.pem",
        "postgresql+psycopg://u:SECRETPW@h/db?sslmode=verify-ca system\nx",
        "postgresql+psycopg://u:SECRETPW@h/db?sslmode=verify-full&sslrootcert=/ca.pem\r\nx",
        "postgresql+psycopg://u:SECRETPW@h/db ?a=1",
        "postgresql+psycopg://u:SECRETPW@h/db\t",
        "postgresql+psycopg://u:SECRETPW@h/d\x00b",
        "postgresql+psycopg://u:a@[SECRETPW]c@h/db",
        "postgresql+psycopg://u:a@[SECRETPW]c@h/db?" + _SSL,
    ],
)
@pytest.mark.parametrize("env", ["dev", "prod"])
def test_a_truncated_or_unread_url_is_refused_in_every_environment(url: str, env: str) -> None:
    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None, environment=env, database_url=url)  # type: ignore[call-arg]
    text = str(info.value) + repr(info.value)
    assert "must be a URL like" in text
    for fragment in ("SECRETPW", "u:a", "c@h"):
        assert fragment not in text


def test_a_trailing_newline_is_dropped_and_the_stored_url_is_the_stripped_one() -> None:
    url = f"postgresql+psycopg://u:pw@h/db?{_SSL}"
    for tail in ("\n", "\r\n"):
        s = Settings(_env_file=None, environment="prod", database_url=url + tail)  # type: ignore[call-arg]
        assert s.database_url.get_secret_value() == url


@pytest.mark.parametrize(
    "host", ["[::1]:5432", "[::1]", "[fe80::1%25eth0]:5432", "[2001:db8::2]:6432", "db.example.com"]
)
def test_ipv6_hosts_with_a_port_or_zone_are_still_accepted(host: str) -> None:
    url = f"postgresql+psycopg://u:pw@{host}/db?{_SSL}"
    assert Settings(_env_file=None, environment="prod", database_url=url)  # type: ignore[call-arg]


# ---- API keys: duplicates, non-ASCII, scope typos ----------------------------------------------


def test_two_apps_with_the_same_secret_are_refused_without_the_secret() -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match="same secret") as info:
        parse_api_key_entries("a:read:SHAREDSECRET-0123456,b:operate:SHAREDSECRET-0123456")
    assert "SHAREDSECRET" not in str(info.value)
    assert "entries 1 and 2" in str(info.value)  # by position, never by the name


def test_a_duplicate_app_name_is_reported_by_entry_positions() -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match="entries 1 and 2 name the same app") as info:
        parse_api_key_entries("dupapp:read:AAAAAAAAAAAAAAAA1,dupapp:read:BBBBBBBBBBBBBBBB2")
    assert "dupapp" not in str(info.value)


@pytest.mark.parametrize(
    "raw", ["ok:read:AAAAAAAAAAAAAAAA1,nocolon", "ok:read:AAAAAAAAAAAAAAAA1,bad name:x"]
)
def test_every_parse_message_states_its_entry_number(raw: str) -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match="entry 2"):
        parse_api_key_entries(raw)


@pytest.mark.parametrize(
    "raw",
    [
        "SWAPPEDSECRET0123:read:short",  # name is a secret, the real secret is too short
        "ok:read:SECRETVALUE0123456789,SWAPPEDSECRET0123:read:SECRETVALUE0123456789",  # same secret
        "ok:read:SECRETVALUE0123456789,SWAPPEDSECRET0123:read:other-caf\u00e9-0123456789",
        "SWAPPEDSECRET0123:operat:SECRETVALUE0123456789",  # scope typo
        "SWAPPEDSECRET0123:read:SECRETVALUE0123456789,SWAPPEDSECRET0123:read:SECRETVALUE9876543210",
    ],
)
def test_a_key_error_names_the_entry_by_position_never_by_its_name(raw: str) -> None:
    from cem.config import parse_api_key_entries

    with pytest.raises(ValueError, match=r"entr(y|ies) \d") as info:
        parse_api_key_entries(raw)
    assert "SWAPPEDSECRET" not in str(info.value)
    assert "SECRETVALUE" not in str(info.value)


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


def test_ingest_max_attempts_fits_its_smallint_column() -> None:
    Settings(_env_file=None, ingest_max_attempts=32767)  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, ingest_max_attempts=40000)  # type: ignore[call-arg]


def test_the_total_http_deadline_must_exceed_the_read_timeout() -> None:
    Settings(_env_file=None, ingest_http_timeout_s=30, ingest_http_total_timeout_s=31)  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, ingest_http_timeout_s=30, ingest_http_total_timeout_s=30)  # type: ignore[call-arg]
    assert Settings(_env_file=None).ingest_http_total_timeout_s > 30  # type: ignore[call-arg]


@pytest.mark.parametrize("timeout", [300, 600])
def test_a_long_http_timeout_alone_still_starts(timeout: float) -> None:
    """An environment that set only CEM_INGEST_HTTP_TIMEOUT_S before the total deadline existed
    must still load: the total follows it (twice, at least 300 s)."""
    s = Settings(_env_file=None, ingest_http_timeout_s=timeout)  # type: ignore[call-arg]
    assert s.http_total_timeout_s == max(300, 2 * timeout) > timeout


def test_rollup_cap_must_exceed_the_lookback_window_and_yesterday() -> None:
    Settings(_env_file=None, environment="dev", rollup_max_days=5, rollup_lookback_days=3)  # type: ignore[call-arg]
    for cap, lookback in ((4, 3), (3, 3), (1, 0)):
        with pytest.raises(ValidationError, match="CEM_ROLLUP_MAX_DAYS must be greater"):
            Settings(  # type: ignore[call-arg]
                _env_file=None,
                environment="dev",
                rollup_max_days=cap,
                rollup_lookback_days=lookback,
            )


def test_rollup_target_crossover_defaults_to_50_and_must_be_at_least_two() -> None:
    assert Settings(_env_file=None).rollup_target_crossover == 50  # type: ignore[call-arg]
    assert Settings(_env_file=None, rollup_target_crossover=2).rollup_target_crossover == 2  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, rollup_target_crossover=1)  # type: ignore[call-arg]


def test_rollup_max_target_days_defaults_to_2000_and_must_be_positive() -> None:
    assert Settings(_env_file=None).rollup_max_target_days == 2000  # type: ignore[call-arg]
    assert Settings(_env_file=None, rollup_max_target_days=1).rollup_max_target_days == 1  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, rollup_max_target_days=0)  # type: ignore[call-arg]


def test_api_read_statement_timeout_setting(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings(_env_file=None).api_read_statement_timeout_ms == 15000  # type: ignore[call-arg]
    monkeypatch.setenv("CEM_API_READ_STATEMENT_TIMEOUT_MS", "0")
    assert Settings(_env_file=None).api_read_statement_timeout_ms == 0  # type: ignore[call-arg]
    for bad in ("-1", "3600001"):
        monkeypatch.setenv("CEM_API_READ_STATEMENT_TIMEOUT_MS", bad)
        with pytest.raises(ValidationError):
            Settings(_env_file=None)  # type: ignore[call-arg]


def test_rollup_statement_timeout_accepts_zero_as_none_and_refuses_negatives() -> None:
    assert Settings(_env_file=None, rollup_statement_timeout_ms=0).rollup_statement_timeout_ms == 0  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, rollup_statement_timeout_ms=-1)  # type: ignore[call-arg]


def test_rollup_statement_timeout_is_bounded_by_postgresqls_maximum() -> None:
    """E12-1: above INT_MAX ms set_config('statement_timeout') fails (22023) for every day; refuse it at startup."""
    top = 2_147_483_647
    assert (
        Settings(_env_file=None, rollup_statement_timeout_ms=top).rollup_statement_timeout_ms == top
    )  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        Settings(_env_file=None, rollup_statement_timeout_ms=top + 1)  # type: ignore[call-arg]
