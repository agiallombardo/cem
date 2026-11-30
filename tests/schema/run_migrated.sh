#!/usr/bin/env bash
# Runs the schema regression scripts (run_all.sh) against a database built by the Alembic migrations (0001 to
# head) instead of the committed draft. A migrated database has to pass exactly what the draft passes.
#
# It creates a uniquely named template database, upgrades it to head, runs run_all.sh with CEM_TEMPLATE_DB set (each
# test database is a copy of the template) and drops the template afterwards, also when the run fails.
#
# Usage (the psql command prefix must talk to the same server that CEM_TEST_DATABASE_URL names; the role needs
# CREATE DATABASE and CREATE EXTENSION, as for run_all.sh):
#   CEM_TEST_DATABASE_URL=postgresql+psycopg://postgres@127.0.0.1:5432/postgres \
#     tests/schema/run_migrated.sh podman exec -i dbarch-pgtest psql -U postgres
# Needs: uv (the repository's environment), bash 3.2 or newer, psql (or the prefix).
set -u
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
if [ -z "${CEM_TEST_DATABASE_URL:-}" ]; then echo "FAIL: CEM_TEST_DATABASE_URL is not set"; exit 1; fi
if [ $# -gt 0 ]; then psql_cmd=("$@"); else psql_cmd=(psql); fi
psql_cmd+=(-X -q)
tpl="cem_mig_template_$$_$(date +%s)"

cleanup() { "${psql_cmd[@]}" -d postgres -c "DROP DATABASE IF EXISTS \"$tpl\" WITH (FORCE)" >/dev/null 2>&1; }
trap cleanup EXIT

"${psql_cmd[@]}" -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"$tpl\"" || { echo "FAIL: cannot create $tpl with the psql command '${psql_cmd[*]}' (does that command connect as a role that may create databases?)"; exit 1; }
# The URL goes through set_main_option, as tests/integration/conftest.py does (migrations/env.py reads it from there).
if ! CEM_TPL_NAME="$tpl" PWD_REPO="$repo" uv run --project "$repo" python -I - <<'PY'
import os

from alembic import command
from alembic.config import Config
from sqlalchemy.engine import make_url

url = make_url(os.environ["CEM_TEST_DATABASE_URL"]).set(database=os.environ["CEM_TPL_NAME"])
cfg = Config(os.path.join(os.environ["PWD_REPO"], "alembic.ini"))
cfg.set_main_option("sqlalchemy.url", url.render_as_string(hide_password=False).replace("%", "%%"))
command.upgrade(cfg, "head")
PY
then
  echo "FAIL: the migrations did not apply to $tpl (does CEM_TEST_DATABASE_URL name the same server as the psql command?)"; exit 1
fi
CEM_TEMPLATE_DB="$tpl" "$here/run_all.sh" "$@"
