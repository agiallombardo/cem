"""Database fixtures for the equivalence tests: a migrated throwaway database, rolled back per test.

They reuse the integration suite's helpers and, like it, need ``CEM_TEST_DATABASE_URL``.
"""

import os
import sys
from pathlib import Path

import pytest

sys.path.append(str(Path(__file__).resolve().parents[2]))  # for the `tests` package


@pytest.fixture(scope="session")
def _cube_dsn():
    if not os.environ.get("CEM_TEST_DATABASE_URL"):
        pytest.skip("CEM_TEST_DATABASE_URL is not set")
    from alembic import command
    from sqlalchemy import make_url
    from tests.integration.conftest import alembic_config, throwaway_database

    with throwaway_database() as url:
        command.upgrade(alembic_config(url), "head")
        yield make_url(url).set(drivername="postgresql").render_as_string(hide_password=False)


@pytest.fixture
def db(_cube_dsn):
    """A psycopg connection whose one transaction is rolled back after the test."""
    import psycopg

    with psycopg.connect(_cube_dsn) as conn:
        # every table refuses writes from a session that is not UTC / ISO
        conn.execute(
            "SELECT set_config('TimeZone', 'UTC', true), "
            "set_config('DateStyle', 'ISO, MDY', true), set_config('cem.actor', 'test', true)"
        )
        yield conn
        conn.rollback()


@pytest.fixture
def seed_feed(db):
    """Register a source system and one feed; returns (source_system_id, feed_id)."""

    def seed(code, entity):
        system = db.execute(
            "INSERT INTO core.source_system (code, name, domain) VALUES (%s, %s, 'ticketing') "
            "ON CONFLICT (code) DO UPDATE SET name = EXCLUDED.name RETURNING source_system_id",
            [code, code],
        ).fetchone()[0]
        feed = db.execute(
            "INSERT INTO landing.feed (source_system_id, entity, description, lands_in, "
            "expected_interval, late_after) VALUES (%s, %s, 'test feed', 'landing', "
            "interval '1 hour', interval '2 hours') RETURNING feed_id",
            [system, entity],
        ).fetchone()[0]
        return system, feed

    return seed
