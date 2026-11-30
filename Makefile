.PHONY: install lint format typecheck test test-integration test-schema test-schema-migrated db-up db-test-create db-migrate serve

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
