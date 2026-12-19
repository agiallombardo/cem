"""Application settings (env prefix ``CEM_``, ``.env`` supported)."""

from __future__ import annotations

import contextlib
import hmac
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import date
from functools import lru_cache
from typing import Annotated, Literal
from urllib.parse import parse_qsl

from pydantic import (
    BaseModel,
    Field,
    PrivateAttr,
    SecretStr,
    StringConstraints,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic_settings.exceptions import SettingsError
from sqlalchemy.engine import make_url

_KEY_NAME = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
MIN_SECRET_LENGTH = 16
Scope = Literal["read", "operate"]
SCOPES: tuple[Scope, ...] = ("read", "operate")
#: Placeholder secrets (``.env.example``) that must never run outside ``dev``.
_PLACEHOLDER_MARKERS = ("change-me", "changeme")


#: Built-in database URL (local development only: outside ``dev`` startup refuses it).
DEFAULT_DATABASE_URL = "postgresql+psycopg://cem:cem@localhost:5432/cem"
#: libpq sslmodes that verify the server certificate (``require`` and below do not).
_VERIFYING_SSLMODES = ("verify-ca", "verify-full")
_DB_DRIVER = "postgresql+psycopg"
#: Fixed texts: none quotes (any part of) the URL, which holds the password.
_DB_URL_SHAPE = (
    "must be a URL like postgresql+psycopg://user:password@host:5432/dbname; percent-encode "
    "special characters in the user or password and in query values (for example @ as %40, "
    ": as %3A, / as %2F, ? as %3F); the URL must not contain spaces or control characters"
)
_DB_URL_DRIVER = f"must use the {_DB_DRIVER} driver (postgresql+psycopg://...)"
_DB_URL_HOST = "must name a database host (or a host= query parameter for a Unix socket)"
_DB_URL_REPEAT = "must not repeat a query parameter"
#: SQLAlchemy's own URL grammar (``make_url``), kept here to read the raw query string: the parsed
#: ``url.query`` has percent-escapes decoded and drops blank values, so it cannot tell an escaped
#: ``%40`` from a password fragment that spilled into the query.
_URL_PARTS = re.compile(
    r"[\w+]+://(?:[^:/]*(?::[^@]*)?@)?"
    r"(?:(?:\[(?P<ipv6>[^/?]+)\]|(?P<ipv4>[^/:?]+))?(?::[^/?]*)?)?"
    r"(?:/[^?]*)?(?:\?(?P<query>.*))?",
)


def _url_parts(url: str) -> tuple[str | None, str] | None:
    """``(host, raw query)`` as the grammar above reads ``url``, or ``None`` when it does not read
    all of it (make_url's own pattern is not anchored, so it silently drops an unread tail)."""
    m = _URL_PARTS.fullmatch(url)
    if m is None:
        return None
    return (m.group("ipv4") or m.group("ipv6")), (m.group("query") or "")


def _raw_query(url: str) -> str:
    parts = _url_parts(url)
    return parts[1] if parts else ""


def _check_url_tls(name: str, raw: str) -> None:
    """One URL must verify the server certificate: sslmode and a CA file (``name`` is the setting)."""
    query = make_url(raw).query
    mode = query.get("sslmode")
    if mode not in _VERIFYING_SSLMODES:
        raise ValueError(
            f"{name} must set sslmode=verify-full (or verify-ca) outside "
            "CEM_ENVIRONMENT=dev, with sslrootcert=<CA file path>; libpq does not use the "
            "system store by default (sslrootcert=system is for verify-full only and may "
            "need SSL_CERT_FILE)"
        )
    # What the engine gets (make_url) decides; the raw query only tells a blank value (which
    # make_url drops) from an absent one. A blank value is an error, never a fall-back:
    # PGSSLROOTCERT is read only when the parameter is absent.
    given = query.get("sslrootcert")
    if isinstance(given, str) and given.strip():
        root = given
    elif "sslrootcert" in dict(parse_qsl(_raw_query(raw), keep_blank_values=True)):
        raise ValueError(
            f"{name}: sslrootcert must not be empty; give sslrootcert=<CA file "
            "path> (PGSSLROOTCERT is read only when the parameter is absent)"
        )
    else:
        root = os.environ.get("PGSSLROOTCERT", "")
    if not root.strip():
        raise ValueError(
            f"{name} must set sslrootcert=<CA file path> outside CEM_ENVIRONMENT=dev, "
            "next to sslmode=verify-full (or verify-ca); libpq does not use the system store "
            "by default (PGSSLROOTCERT is also read when the parameter is absent; "
            "sslrootcert=system is for verify-full only and may need SSL_CERT_FILE)"
        )
    if mode == "verify-ca" and root.strip() == "system":
        raise ValueError(
            f"{name}: sslrootcert=system needs sslmode=verify-full; use "
            "sslrootcert=<CA file path> with verify-ca"
        )


@dataclass(frozen=True, slots=True)
class ApiKey:
    """One calling app: its bearer secret and what it may do (``operate`` implies ``read``)."""

    name: str
    secret: str = field(repr=False)  # never in repr / logs
    scope: Scope
    legacy: bool = False  # configured as ``name:secret`` (no scope), so read-only


def parse_api_key_entries(raw: str) -> dict[str, ApiKey]:
    """Parse ``name:scope:secret,name2:scope:secret2`` into ``{name: ApiKey}``.

    ``scope`` is ``read`` or ``operate`` (write routes need ``operate``). The deprecated form
    ``name:secret`` is still accepted and means read-only. The name identifies the calling app (the
    ``app`` half of the audit actor); the secret is the bearer token. Raises ``ValueError`` (never
    quoting the input) on anything malformed so a bad deploy fails at startup. A message names an
    entry by its position ("entry 2"), never by the name taken from the input: that name may be a
    secret written in the wrong place.
    """
    keys: dict[str, ApiKey] = {}
    positions: dict[str, int] = {}  # name -> 1-based position of its entry (names are not echoed)
    position = 0
    for item in raw.split(","):
        entry = item.strip()
        if not entry:
            continue
        position += 1
        name, sep, rest = entry.partition(":")
        name, rest = name.strip(), rest.strip()
        if not sep or not name or not rest:
            raise ValueError(
                f"CEM_API_KEYS entry {position} must look like 'app-name:scope:secret'"
            )
        if not _KEY_NAME.fullmatch(name):
            raise ValueError(
                f"CEM_API_KEYS entry {position}: the app name may use letters, digits, '.', '_' "
                f"and '-' only (1 to 64 characters)"
            )
        maybe_scope, sep2, tail = rest.partition(":")
        scope: Scope
        if sep2 and maybe_scope.strip() in SCOPES:
            scope = "read" if maybe_scope.strip() == "read" else "operate"
            secret, legacy = tail.strip(), False
        else:
            scope, secret, legacy = "read", rest, True
        if not secret:
            raise ValueError(
                f"CEM_API_KEYS entry {position} must look like 'app-name:scope:secret'"
            )
        if legacy and ":" in secret and len(secret.partition(":")[0]) < MIN_SECRET_LENGTH:
            # 'app:operat:secret' (a scope typo) would otherwise become a useless read-only key.
            # A legacy secret whose first part is 16+ characters with ':' in it is accepted.
            raise ValueError(
                f"CEM_API_KEYS entry {position} has an unknown scope (use read or operate); "
                f"a secret with ':' in it needs a scope before it"
            )
        if not secret.isascii():
            raise ValueError(f"CEM_API_KEYS entry {position}: the secret must be ASCII")
        if len(secret) < MIN_SECRET_LENGTH:
            raise ValueError(
                f"CEM_API_KEYS entry {position}: the secret is shorter than {MIN_SECRET_LENGTH}"
            )
        if name in keys:
            raise ValueError(
                f"CEM_API_KEYS entries {positions[name]} and {position} name the same app"
            )
        for other in keys.values():
            if hmac.compare_digest(other.secret.encode(), secret.encode()):
                raise ValueError(
                    f"CEM_API_KEYS entries {positions[other.name]} and {position} have the same "
                    f"secret"
                )
        keys[name] = ApiKey(name, secret, scope, legacy)
        positions[name] = position
    return keys


def parse_api_keys(raw: str) -> dict[str, str]:
    """``{name: secret}`` view of :func:`parse_api_key_entries` (scopes dropped)."""
    return {name: k.secret for name, k in parse_api_key_entries(raw).items()}


def is_placeholder_secret(secret: str) -> bool:
    lowered = secret.lower()
    return any(marker in lowered for marker in _PLACEHOLDER_MARKERS)


class SourceLimit(BaseModel):
    """Per-source-system override of the HTTP gate. A missing field falls back to the global default."""

    max_concurrency: int | None = Field(None, ge=1)
    rate_per_s: float | None = Field(None, ge=0)  # 0 = unlimited


class Settings(BaseSettings):
    # hide_input_in_errors: a validation error must never print the offending value (it may be a secret).
    model_config = SettingsConfigDict(
        env_prefix="CEM_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    # Required, no default: a deployment must say what it is (it gates /docs, placeholder keys and
    # the ``environment`` field of every log event). ``.env.example`` sets ``dev``.
    environment: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_json: bool = True

    # Async psycopg URL. Behind the Azure transaction-mode pooler (see cem.db.engine). Outside
    # CEM_ENVIRONMENT=dev it must carry sslmode=verify-full (or verify-ca) and sslrootcert=<CA file
    # path> (see ``_check_database_tls``).
    database_url: SecretStr = SecretStr(DEFAULT_DATABASE_URL)
    # The API's own connection, as a role with only the rights its routes need (``cem db api-role
    # grant``). Unset: the API falls back to ``database_url`` (the owner) and logs a warning at
    # startup. Migrations, the worker, the scheduler and the CLI always use ``database_url``. The
    # same URL rules and TLS rules apply to it.
    api_database_url: SecretStr | None = None
    # Outside dev an API without its own role (unset, or the same role and database as
    # database_url) is refused at startup, unless this is "allow" (then the startup warning only).
    api_database_url_fallback: Literal["allow"] | None = None
    # A worker needs db_pool_size + db_max_overflow >= concurrency * (ingest_bundle_max + 1) + 1.
    db_pool_size: int = Field(10, ge=1)
    db_max_overflow: int = Field(10, ge=0)
    db_pool_recycle_s: int = Field(1800, ge=0)

    # Comma-separated "app-name:scope:secret" (scope read | operate; the old "app-name:secret" is
    # read-only and deprecated). Empty means every authenticated call is refused.
    api_keys: SecretStr = SecretStr("")
    # Transaction-local statement_timeout for API read routes (ms; 0 = none, max one hour).
    api_read_statement_timeout_ms: int = Field(15_000, ge=0, le=3_600_000)

    ingest_batch_size: int = Field(500, ge=1, le=10_000)
    # Comma-separated dotted module or package names outside cem.ingestion.sources whose @register
    # loaders are imported after the built-ins (the way to add a source without editing CEM).
    ingest_source_modules: str = ""

    # Daily rollups (cem summary rollup): most days built per table per pass, days re-built behind
    # yesterday for late records, seconds between passes of --loop, and the first day to build.
    rollup_max_days: int = Field(100, ge=1)
    rollup_lookback_days: int = Field(3, ge=0)
    rollup_max_target_days: int = Field(
        2000, ge=1
    )  # identity-scoped days rebuilt per table per pass
    # A day wanted by at least this many identity targets is built in full instead (one statement for all
    # identities is cheaper than that many per-identity statements).
    rollup_target_crossover: int = Field(50, ge=2)
    rollup_interval_s: float = Field(3600.0, gt=0)
    # Statement timeout (ms) of every day and target build of the rollup; None or 0 keeps the role/database default.
    # at most PostgreSQL's statement_timeout maximum (INT_MAX ms): above it every day's set_config fails (22023)
    rollup_statement_timeout_ms: int | None = Field(None, ge=0, le=2_147_483_647)
    rollup_start_date: date | None = None  # default: the first ticket open / alert receipt day

    # Job queue / workers (cem.ingestion.worker, cem.ingestion.scheduler).
    ingest_lease_s: int = Field(120, ge=5)  # a running job's lease; heartbeat renews it
    ingest_heartbeat_s: float = Field(30.0, gt=0)
    ingest_poll_s: float = Field(5.0, gt=0)  # idle worker sleep
    ingest_scheduler_tick_s: float = Field(30.0, gt=0)
    # How often the scheduler reads landing.v_late_feed to log feed_late / feed_recovered (once at
    # start); 0 turns the check off.
    ingest_late_check_interval_s: float = Field(300.0, ge=0)
    ingest_bundle_max: int = Field(
        5, ge=1
    )  # places of a worker slot: jobs it runs at once (a new bundle is one source system's)
    ingest_max_attempts: int = Field(5, ge=1, le=32767)  # smallint column
    # Caps on what a caller (API or CLI) may ask for when starting a job.
    ingest_backfill_max_days: int = Field(
        800, ge=1
    )  # longest backfill window; spec backfill is 18 months
    ingest_api_max_priority: int = Field(100, ge=1)  # callers cannot outrank scheduled deltas (100)
    ingest_max_pages_per_run: int = Field(
        100_000, ge=1
    )  # per backfill chunk / full_compare pass: a run that pages past this fails (loop guard)
    # full_compare: the sweep refuses to mark more than this share of a feed's live records deleted in
    # one run (a broken or empty source listing must never wipe a feed). Raise it for a planned purge.
    ingest_full_compare_max_delete_ratio: float = Field(0.2, gt=0, le=1)
    ingest_full_compare_sweep_batch: int = Field(10_000, ge=1)  # current keys scanned per sweep txn
    # full_compare: a pass that would mark at most this many keys deleted is allowed whatever the share
    ingest_full_compare_always_allow: int = Field(0, ge=0)
    # parity: most differences one run stores in landing.parity_diff (kept forever). A run that finds
    # more stops 'failed' with parity_run.truncated = true (a bad key map must not write tens of
    # millions of permanent rows).
    ingest_parity_max_diffs: int = Field(1_000_000, ge=1)
    ingest_retry_base_s: float = Field(30.0, gt=0)
    ingest_retry_max_s: float = Field(3600.0, gt=0)
    ingest_source_max_concurrency: int = Field(
        2, ge=1
    )  # in-flight requests per source system, per process
    ingest_source_rate_per_s: float = Field(
        5.0, ge=0
    )  # token bucket per source system; 0 = unlimited
    # Per source-system override of the two limits above, keyed by source system code. Env form:
    # CEM_INGEST_SOURCE_LIMITS='{"salesforce": {"max_concurrency": 4, "rate_per_s": 10}}'.
    # Like the defaults these are enforced PER PROCESS (see cem.ingestion.session): N worker
    # processes against one source may send N times this rate. Size them as limit / processes.
    ingest_source_limits: dict[str, SourceLimit] = Field(default_factory=dict)
    ingest_http_timeout_s: float = Field(30.0, gt=0)
    # Hard ceiling on one whole HTTP exchange (headers and body), taken after the wait for a
    # concurrency permit and a rate-limit token. The timeout above is per read, so a server that
    # drips bytes never trips it; this one does. Unset: max(300, 2 x ingest_http_timeout_s). A value
    # set explicitly must exceed ingest_http_timeout_s.
    ingest_http_total_timeout_s: float | None = Field(None, gt=0)
    # Overall deadline, in seconds, for the first page of a staged (dlt) job, which extracts the whole
    # feed. Unset: no limit besides the lease and the shutdown grace. When it passes, the extract is
    # told to stop (between pages), nothing is recorded, and the run fails at once (the scheduler enqueues the feed again after its retry hold-off).
    ingest_staged_extract_timeout_s: float | None = Field(None, gt=0)
    # On SIGTERM a worker lets running jobs finish their current page for this long, then cancels
    # them (the open page rolls back; the worker releases the job at once, no attempt spent, and it
    # resumes from its last committed page; only if that release fails does the lease expire and
    # a reclaim, which costs an attempt, take it).
    ingest_shutdown_grace_s: float = Field(30.0, ge=0)

    # Shadow hashes are purged this many days after the shadow job finishes (owner ruling: 30; the
    # database refuses less). Job history itself is kept forever.
    shadow_retention_days: int = Field(30, ge=30)

    # Template loader only (cem.ingestion.sources.example_http).
    example_http_url: str | None = None
    example_http_token: SecretStr | None = None  # sent as a Bearer header; never put it in the URL

    # OpenRouter (cem.llm.openrouter; only the read-only agent calls it). All optional: a call without the key or
    # its model fails, the app starts without them.
    openrouter_api_key: SecretStr | None = None
    openrouter_chat_model: str | None = None
    openrouter_embedding_model: str | None = None

    # The read-only agent (cem.agent; POST /api/v1/agent/ask, ``cem agent ask``). All optional: the
    # app starts without them and the agent answers 503 / exits 2 naming what is missing. Records come
    # from the CEM API with a ``read`` key of its own; totals from Cube with a short-lived token signed
    # with Cube's API secret. Needs the OpenRouter settings above too.
    agent_api_url: str | None = None  # base URL of the CEM API, e.g. http://localhost:8000
    agent_api_key: SecretStr | None = None
    cube_api_url: str | None = None  # base URL of Cube, e.g. http://localhost:4000
    cube_api_secret: SecretStr | None = None  # CUBEJS_API_SECRET
    agent_timeout_s: float = Field(90.0, gt=0)  # the whole ask, model and tool calls together
    agent_max_tokens: int = Field(1500, ge=1)  # sent as max_tokens on every model call
    agent_max_tool_calls: int = Field(12, ge=1)  # tool calls per ask; then the model must answer
    agent_max_concurrency: int = Field(4, ge=1)  # asks running at once per process; more get 503

    _api_keys: dict[str, ApiKey] = PrivateAttr(default_factory=dict)

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper_level(cls, value: object) -> object:
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("api_database_url_fallback", mode="before")
    @classmethod
    def _blank_fallback_is_unset(cls, value: object) -> object:
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("api_database_url", mode="before")
    @classmethod
    def _blank_api_url_is_unset(cls, value: object) -> object:
        # ``CEM_API_DATABASE_URL=`` (an empty line in .env or a compose variable) means unset.
        if isinstance(value, str) and not value.strip():
            return None
        if isinstance(value, SecretStr) and not value.get_secret_value().strip():
            return None
        return value

    @field_validator("database_url", "api_database_url", mode="after")
    @classmethod
    def _valid_database_url(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        # A secret file ends in a newline: that one is not part of the URL. Any other whitespace or
        # control character is refused before parsing (make_url stops reading at a newline, so what
        # follows it would be checked by nobody and still reach the driver).
        text = value.get_secret_value().rstrip("\r\n")
        if any(c.isspace() or not c.isprintable() for c in text):
            raise ValueError(_DB_URL_SHAPE)
        # make_url quotes a fragment of the URL (it can hold the password) in its error: replace
        # the message and drop the cause so neither reaches a traceback, a log or stderr.
        try:
            url = make_url(text)
        except Exception:
            raise ValueError(_DB_URL_SHAPE) from None
        if url.drivername != _DB_DRIVER:
            raise ValueError(_DB_URL_DRIVER)
        if any(isinstance(v, tuple) for v in url.query.values()):
            raise ValueError(_DB_URL_REPEAT)
        # An unescaped '@' in the password leaves part of it in the host or database name, or in a
        # tail make_url does not read (``u:a@[SEC]c@h/db``): our copy of its grammar must read the
        # whole URL and agree with it on the host.
        if "@" in (url.host or "") or "@" in (url.database or ""):
            raise ValueError(_DB_URL_SHAPE)
        parts = _url_parts(text)
        if parts is None or parts[0] != url.host:
            raise ValueError(_DB_URL_SHAPE)
        # An unescaped '@' in the password can also land in the query string (``u:p@SEC?w@h/db``):
        # no key or value may hold a raw '@' or '?' (a percent-escaped one is fine).
        raw_query = parts[1]
        if "@" in raw_query or "?" in raw_query:
            raise ValueError(_DB_URL_SHAPE)
        pairs = parse_qsl(raw_query, keep_blank_values=True)
        if len({k for k, _ in pairs}) != len(pairs):
            raise ValueError(_DB_URL_REPEAT)
        if not (url.host or url.query.get("host")):
            raise ValueError(_DB_URL_HOST)
        return SecretStr(text)

    @model_validator(mode="after")
    def _check_rollup_cap(self) -> Settings:
        """The cap must leave room beyond the lookback window and yesterday, or gaps and queued
        rebuilds never get a day."""
        if self.rollup_max_days <= self.rollup_lookback_days + 1:
            raise ValueError(
                "CEM_ROLLUP_MAX_DAYS must be greater than CEM_ROLLUP_LOOKBACK_DAYS + 1 "
                f"(got {self.rollup_max_days} and {self.rollup_lookback_days})"
            )
        return self

    @model_validator(mode="after")
    def _check_database_tls(self) -> Settings:
        """Outside ``dev``: the database connections must verify the server certificate."""
        if self.environment == "dev":
            return self
        raw = self.database_url.get_secret_value()
        if raw == DEFAULT_DATABASE_URL:
            raise ValueError(
                "CEM_DATABASE_URL is the built-in development default; set a real URL outside "
                "CEM_ENVIRONMENT=dev"
            )
        _check_url_tls("CEM_DATABASE_URL", raw)
        if self.api_database_url is not None:
            _check_url_tls("CEM_API_DATABASE_URL", self.api_database_url.get_secret_value())
        return self

    @model_validator(mode="after")
    def _check_heartbeat(self) -> Settings:
        # A heartbeat that is not well inside the lease loses jobs to a single missed beat.
        if self.ingest_heartbeat_s * 3 > self.ingest_lease_s:
            raise ValueError("CEM_INGEST_HEARTBEAT_S must be at most CEM_INGEST_LEASE_S / 3")
        return self

    def source_modules(self) -> list[str]:
        """``ingest_source_modules`` as a list of names (blank entries dropped, order kept)."""
        return [m.strip() for m in self.ingest_source_modules.split(",") if m.strip()]

    def source_limits(self, source_system: str) -> tuple[int, float]:
        """(max in-flight requests, requests per second; 0 = unlimited) for one source system."""
        o = self.ingest_source_limits.get(source_system)
        conc = o.max_concurrency if o else None
        rate = o.rate_per_s if o else None
        return (
            self.ingest_source_max_concurrency if conc is None else conc,
            self.ingest_source_rate_per_s if rate is None else rate,
        )

    @model_validator(mode="after")
    def _check_http_deadline(self) -> Settings:
        if self.ingest_http_total_timeout_s is None:
            self.ingest_http_total_timeout_s = max(300.0, 2 * self.ingest_http_timeout_s)
        elif self.ingest_http_total_timeout_s <= self.ingest_http_timeout_s:
            raise ValueError(
                "CEM_INGEST_HTTP_TOTAL_TIMEOUT_S must be greater than CEM_INGEST_HTTP_TIMEOUT_S"
            )
        return self

    @property
    def http_total_timeout_s(self) -> float:
        """The deadline of one whole HTTP exchange (resolved at load: never None)."""
        value = self.ingest_http_total_timeout_s
        return value if value is not None else max(300.0, 2 * self.ingest_http_timeout_s)

    @model_validator(mode="after")
    def _parse_keys(self) -> Settings:
        keys = parse_api_key_entries(self.api_keys.get_secret_value())
        if self.environment != "dev":
            placeholders = [
                str(i) for i, k in enumerate(keys.values(), 1) if is_placeholder_secret(k.secret)
            ]
            if placeholders:
                raise ValueError(
                    "CEM_API_KEYS uses a placeholder secret (contains 'change-me') in "
                    f"entry {', '.join(placeholders)}; generate real secrets outside "
                    "CEM_ENVIRONMENT=dev"
                )
        self._api_keys = keys
        return self

    @property
    def api_key_map(self) -> dict[str, str]:
        """Calling-app name to bearer secret."""
        return {name: k.secret for name, k in self._api_keys.items()}

    @property
    def api_key_entries(self) -> dict[str, ApiKey]:
        """Calling-app name to its key (secret and scope)."""
        return self._api_keys

    @property
    def is_dev(self) -> bool:
        return self.environment == "dev"


@lru_cache
def get_settings() -> Settings:
    return Settings()


def _identity(url: str) -> tuple[str | None, str, int, str | None]:
    u = make_url(url)
    host = str(u.query.get("host") or u.host or "")
    return (u.username, host.lower(), u.port or 5432, u.database)


def api_fallback_reason(settings: Settings) -> Literal["unset", "same_role"] | None:
    """Why the API has no role of its own: ``CEM_API_DATABASE_URL`` is unset, or it names the same
    user, host, port and database as ``CEM_DATABASE_URL`` (parsed, not compared as text). None: it
    has one."""
    api = settings.api_database_url
    if api is None:
        return "unset"
    if _identity(api.get_secret_value()) == _identity(settings.database_url.get_secret_value()):
        return "same_role"
    return None


def describe_config_error(exc: ValidationError | SettingsError) -> list[str]:
    """One line per problem, naming the setting and the rule, never the value supplied."""
    if isinstance(exc, SettingsError):
        return [f"{exc}"]
    lines = []
    for err in exc.errors(include_input=False, include_url=False, include_context=False):
        loc = ".".join(str(p) for p in err["loc"])
        name = f"CEM_{loc.split('.')[0].upper()}" if loc else "settings"
        msg = err["msg"].removeprefix("Value error, ")
        lines.append(f"{name}: {msg}")
    return lines


def get_settings_or_exit() -> Settings:
    """``get_settings()`` for process entry points: a bad configuration prints the setting names
    and rules (never the values) to stderr and exits 2."""
    try:
        return get_settings()
    except (ValidationError, SettingsError) as exc:
        lines = ["error: invalid configuration", *(f"  {m}" for m in describe_config_error(exc))]
        if sys.stderr is not None:  # no stderr (2>&-): print nothing, never fall to stdout
            try:
                for line in lines:
                    print(line, file=sys.stderr)
            except UnicodeError:
                raise
            except (OSError, ValueError):  # a dead stderr must not replace exit 2
                with contextlib.suppress(OSError, ValueError, AttributeError, TypeError):
                    devnull = os.open(os.devnull, os.O_WRONLY)
                    try:
                        os.dup2(devnull, sys.stderr.fileno())
                    finally:
                        os.close(devnull)
        raise SystemExit(2) from None
