.PHONY: install lint format typecheck test test-extra test-all migration-manifest test-integration test-schema test-schema-migrated db-up db-test-create db-migrate serve

# Container engine: `make db-up CONTAINER=podman` (uses `podman compose`, which needs a compose provider
# such as docker-compose or podman-compose; or set COMPOSE=podman-compose).
CONTAINER ?= docker
COMPOSE ?= $(CONTAINER) compose
TEST_DB_URL ?= postgresql+psycopg://cem:cem@localhost:5432/cem_test
# psql command prefix of the schema tests (a role that may CREATE DATABASE and CREATE EXTENSION), e.g.
# PSQL="podman exec -i dbarch-pgtest psql -U postgres"; test-schema-migrated also needs TEST_DB_URL on the same server.
PSQL ?= psql

install:
	uv sync

lint:
	uv run ruff check .
	uv run ruff format --check .

format:
	uv run ruff check --fix .
	uv run ruff format .

typecheck:
	uv run mypy src

test:
	uv run pytest -m "not integration"

# Suites `make test` never runs (pyproject testpaths = ["tests"]): the Cube model tests (their DB-backed tests skip
# without CEM_TEST_DATABASE_URL) and the skills' own tests. CI runs the same commands.
test-extra:
	uv run pytest cube/tests -q
	uv run pytest skills/building-apis/scripts/tests -q
	uv run pytest skills/lint-and-check/scripts/test_detect_checks.py -q
	uv run python -I skills/database-architect/scripts/tests/run_tests.py

# Everything CI's lint-type-unit and extra-suites jobs run, in one command (not the integration job).
test-all: lint typecheck test test-extra

# Rewrites migrations/MANIFEST.sha256 (the pin tests/unit/test_migration_manifest.py checks). New lines are added;
# a changed hash is refused (see the policy in that test; the generator takes --force, this target does not).
migration-manifest:
	uv run python scripts/migration_manifest.py

test-schema:
	tests/schema/run_all.sh $(PSQL)

test-schema-migrated:
	CEM_TEST_DATABASE_URL=$(TEST_DB_URL) tests/schema/run_migrated.sh $(PSQL)

db-up:
	$(COMPOSE) up -d --wait postgres

db-test-create:
	-$(COMPOSE) exec -T postgres psql -U cem -d postgres -c "CREATE DATABASE cem_test"

db-migrate:
	uv run cem db upgrade

test-integration: db-up db-test-create
	CEM_TEST_DATABASE_URL=$(TEST_DB_URL) uv run pytest -m integration

serve:
	uv run cem serve
