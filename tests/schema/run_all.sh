#!/usr/bin/env bash
# Runs every SQL regression script in this directory, each against its own fresh database built from the
# committed schema, and fails if any ok_* cell is false (or NULL), any ERROR line appears, or a script
# prints a NOTICE FAIL line.
#
# Usage:
#   ./run_all.sh                                   psql from PATH, connection from PG* environment variables
#   ./run_all.sh podman exec -i dbarch-pgtest psql -U postgres
#                                                  any psql command prefix (scripts are fed on stdin)
# Environment:
#   CEM_TEST_DB_PREFIX  prefix of the throw-away databases (default cem_schema_test)
#   CEM_KEEP_DB=1       keep the databases (default: drop them at the end)
#   CEM_SCHEMA          schema file (default: the committed draft)
# The connecting role must be able to CREATE DATABASE and CREATE EXTENSION. Needs bash and psql only.
set -u
here=$(cd "$(dirname "$0")" && pwd)
schema=${CEM_SCHEMA:-$here/../../docs/superpowers/specs/2026-11-27-cem-schema-draft.sql}
prefix=${CEM_TEST_DB_PREFIX:-cem_schema_test}
if [ $# -gt 0 ]; then psql_cmd=("$@"); else psql_cmd=(psql); fi
psql_cmd+=(-X -q)
scripts=(smoke3 smoke4 feed_test round3_regression round4_regression)
# further round5_*.sql scripts, when present, run last
for f in "$here"/round5_*.sql; do [ -e "$f" ] && scripts+=("$(basename "$f" .sql)"); done

# Prints one line per problem found in a psql output file (unaligned output: ok_* header line, then rows).
check_output() {
  awk -F'|' '
    /ERROR:  / { print "unexpected error: " $0; next }
    /NOTICE:  FAIL/ { print "failed check: " $0; next }
    inblock {
      if (NF == nh && !(NF == 1 && $1 == "")) {
        valid = 1
        for (i = 1; i <= NF; i++) if (isok[i] && $i != "t" && $i != "f" && $i != "NULL") valid = 0
        if (valid) {
          for (i = 1; i <= NF; i++) if (isok[i] && $i != "t") print "ok_ cell is " $i ": " name[i]
          next
        }
      }
      inblock = 0
    }
    {
      has = 0
      for (i = 1; i <= NF; i++) if ($i ~ /^ok_[A-Za-z0-9_]*$/) has = 1
      if (has) { nh = NF; inblock = 1; for (i = 1; i <= NF; i++) { isok[i] = ($i ~ /^ok_/); name[i] = $i } }
    }
  ' "$1"
}

run() { "${psql_cmd[@]}" "$@"; }

status=0
dbs=()
cleanup() {
  [ "${CEM_KEEP_DB:-0}" = 1 ] && return
  for d in "${dbs[@]}"; do run -d postgres -c "DROP DATABASE IF EXISTS \"$d\"" >/dev/null 2>&1; done
}
trap cleanup EXIT

tmp=$(mktemp -d)
for s in "${scripts[@]}"; do
  db="${prefix}_${s}_$$"
  dbs+=("$db")
  if ! run -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"$db\"" -c "ALTER DATABASE \"$db\" SET timezone = 'UTC'" >/dev/null; then
    echo "FAIL $s: cannot create database $db"; status=1; continue
  fi
  if ! run -d "$db" -v ON_ERROR_STOP=1 < "$schema" > "$tmp/schema.out" 2>&1; then
    echo "FAIL $s: schema did not apply"; tail -5 "$tmp/schema.out"; status=1; continue
  fi
  run -d "$db" -A -P null=NULL -P footer=off < "$here/$s.sql" > "$tmp/$s.out" 2>&1
  problems=$(check_output "$tmp/$s.out")
  cells=$(grep -c '^ok_\|[|]ok_' "$tmp/$s.out")
  if [ -n "$problems" ]; then
    echo "FAIL $s"; echo "$problems" | sed 's/^/    /'; status=1
  elif [ "$cells" -eq 0 ]; then
    echo "FAIL $s: no ok_* column found in the output (script did not run?)"; status=1
  else
    echo "ok   $s ($cells ok_* result sets)"
  fi
done
rm -rf "$tmp"
[ $status -eq 0 ] && echo "ALL PASSED" || echo "FAILED"
exit $status
