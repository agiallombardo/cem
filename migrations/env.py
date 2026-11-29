"""Alembic environment: online migrations only, URL from the app settings.

Migrations are raw SQL files (the schema is SQL-first; there are no ORM models to autogenerate
from). The sync psycopg driver is used: ``postgresql+psycopg://`` serves both sync and async.
Tests may pass a URL via ``config.set_main_option('sqlalchemy.url', ...)``.
"""

from alembic import context
from sqlalchemy import create_engine, pool

from cem.config import get_settings

config = context.config

if context.is_offline_mode():
    raise RuntimeError("offline (--sql) migrations are not supported: files run as raw SQL")

url = config.get_main_option("sqlalchemy.url") or get_settings().database_url.get_secret_value()
connectable = create_engine(url, poolclass=pool.NullPool, connect_args={"prepare_threshold": None})

with connectable.connect() as connection:
    context.configure(connection=connection, target_metadata=None)
    with context.begin_transaction():
        context.run_migrations()
connectable.dispose()
