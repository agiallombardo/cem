#!/bin/sh
# Runs once, when the data volume is created. With age preloaded, a database that lacks the extension
# refuses TRUNCATE ('schema "ag_catalog" does not exist'), so template1 (every database created later)
# and the development database get it. `cem db extensions enable age` then finds it in place.
set -eu
for db in template1 "${POSTGRES_DB:-postgres}"; do
  psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$db" -c "CREATE EXTENSION IF NOT EXISTS age"
done
