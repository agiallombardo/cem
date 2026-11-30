"""Alembic environment: online migrations only, URL from the app settings.

Migrations are raw SQL files (the schema is SQL-first; there are no ORM models to autogenerate
from). The sync psycopg driver is used: ``postgresql+psycopg://`` serves both sync and async.
Tests may pass a URL via ``config.set_main_option('sqlalchemy.url', ...)``.
"""

from alembic import context
from alembic.util import CommandError
from pydantic import ValidationError
from pydantic_settings.exceptions import SettingsError
from sqlalchemy import create_engine, pool

from cem.config import describe_config_error, get_settings

config = context.config

if context.is_offline_mode():
    raise CommandError("offline (--sql) migrations are not supported: files run as raw SQL")

url = config.get_main_option("sqlalchemy.url")
if not url:
    try:
        url = get_settings().database_url.get_secret_value()
    except (ValidationError, SettingsError) as exc:
        # Names the settings and rules, never a value (describe_config_error).
        raise CommandError(
            "invalid configuration: " + "; ".join(describe_config_error(exc))
        ) from None
try:
    connectable = create_engine(
        url, poolclass=pool.NullPool, connect_args={"prepare_threshold": None}
    )
except Exception:
    # A URL parse error quotes part of the URL (a password): say only that it is invalid.
    raise CommandError("the database URL is not valid") from None

with connectable.connect() as connection:
    # One transaction per migration: a migration's locks are released when IT commits, not held to
    # the end of the whole upgrade chain (a lock taken by 0003 would otherwise block loaders through
    # 0004..head). A failed migration rolls back alone; the ones before it stay applied and stamped.
    context.configure(connection=connection, target_metadata=None, transaction_per_migration=True)
    with context.begin_transaction():
        context.run_migrations()
connectable.dispose()
