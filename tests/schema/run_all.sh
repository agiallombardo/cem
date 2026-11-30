#!/usr/bin/env bash
# Runs every SQL regression script in this directory, each against its own fresh database built from the
# committed schema. A script passes only when ALL of these hold (the rule is also stated in README.md):
#   1. psql exits 0;
#   2. the output holds no "ERROR:" / "FATAL:" line, no psql message (invalid command, unterminated quoted
#      string, no rows returned for \gset, lost connection, ...) and no "NOTICE:  FAIL" line;
#   3. the last line of the output is END_OF_SCRIPT (every script ends with \echo END_OF_SCRIPT, so a script that
#      died or was cut off half way cannot pass);
#   4. every result set with an ok_* column has at least one row, and every ok_* cell in it is t
#      (f and NULL both fail; a header with no row fails);
#   5. at least one such result set exists.
# The output is parsed with the unit separator (0x1f) as field separator, so a "|" in data cannot shift columns, and
# with the row-count footer on, which closes each result set and lets a cell with a newline be rebuilt into its row.
#
# Usage:
#   ./run_all.sh                                   psql from PATH, connection from PG* environment variables
#   ./run_all.sh podman exec -i dbarch-pgtest psql -U postgres
#                                                  any psql command prefix (the script is fed with -f -)
# Environment:
#   CEM_TEST_DB_PREFIX  prefix of the throw-away databases (default cem_schema_test)
#   CEM_KEEP_DB=1       keep the databases (default: drop them at the end)
#   CEM_SCHEMA          schema file (default: the committed draft)
#   CEM_TEMPLATE_DB     name of a database already built by the migrations (run_migrated.sh makes one): every test
#                       database is created TEMPLATE "<name>" instead of empty and the schema file is NOT applied.
#                       The template must have no open connection. The same scripts and the same rules apply:
#                       a migrated database has to pass what the draft passes.
# The connecting role must be able to CREATE DATABASE and CREATE EXTENSION (round5_misc, round5_paths, round5_queue,
# round6_cutover, round6_guards, round6_queue, round7_cutover, round7_guards and round8_fixes also need the dblink extension from
# postgresql-contrib to be installable; find them with: grep -l dblink *.sql). round6_cutover also creates and drops
# a role (it tests a direct write as a non-superuser). Needs bash (3.2 is enough) and psql only.
set -u
# The schema refuses writes from a session that is not UTC / ISO, MDY. The databases below are pinned to both;
# these exports pin a local psql too (a caller's PGTZ or PGDATESTYLE would otherwise override the database
# default). A psql run through "podman exec" does not see them, so the effective settings are checked below.
export PGTZ=UTC
export PGDATESTYLE='ISO, MDY'
here=$(cd "$(dirname "$0")" && pwd)
schema=${CEM_SCHEMA:-$here/../../docs/superpowers/specs/2026-11-27-cem-schema-draft.sql}
template=${CEM_TEMPLATE_DB:-}
prefix=${CEM_TEST_DB_PREFIX:-cem_schema_test}
fs=$(printf '\037')
if [ $# -gt 0 ]; then psql_cmd=("$@"); else psql_cmd=(psql); fi
psql_cmd+=(-X -q)
scripts=(smoke3 smoke4 feed_test round3_regression round4_regression)
# every further round5_*.sql, round6_*.sql, round7_*.sql and round8_*.sql script runs after them
for f in "$here"/round5_*.sql "$here"/round6_*.sql "$here"/round7_*.sql "$here"/round8_*.sql; do [ -e "$f" ] && scripts+=("$(basename "$f" .sql)"); done

# Reads one psql output file (-A, field separator 0x1f, NULL shown as NULL, footer ON) and prints one line per
# problem. The last line is "@@SETS n": the number of ok_* result sets that had at least one valid row.
# The footer is what ends a result set: psql prints "(N rows)" after it, so a set is the lines from its header to that
# line, whatever they contain. Rows are rebuilt from those lines by the header's field count, which makes a newline
# inside a cell harmless (a line with too few fields is joined with the next one until the row is complete), and the
# number of rows found must equal N, so a row that cannot be rebuilt cannot go unseen. (A cell with a newline in the
# LAST column of the LAST row leaves a partial line behind: it is accepted because the rows already add up to N.)
check_output() {
  awk -v FS="$fs" '
    function finish(   n) {
      n = $0; gsub(/[^0-9]/, "", n); n += 0
      if (n == 0) print "ok_ header with no row: " names
      else if (rows != n) print "ok_ result set has " n " rows but " rows " could be read from it: " names
      inblock = 0; hp = 0
    }
    $0 != "" { last = $0 }
    /ERROR:  |FATAL:  / { print "unexpected error: " $0; next }
    /NOTICE:  FAIL/ { print "failed check: " $0; next }
    /^psql:.*(error:|invalid command|unterminated|no rows returned|invalid variable|connection to server)/ { print "psql message: " $0; next }
    /^(invalid command|unterminated quoted|no rows returned|invalid variable|connection to server)/ { print "psql message: " $0; next }
    inblock {
      if ($0 ~ /^\([0-9]+ rows?\)$/) { finish(); next }
      buf = hp ? buf "\n" $0 : $0
      hp = 1
      tmp = buf; gsub(/\n/, "\001", tmp)           # (BSD awk splits on a newline inside a string; keep it out of split)
      nf = split(tmp, cell, FS)
      if (nf < nh) next                          # a cell holds a newline: the rest of the row is on the next line
      hp = 0
      if (nf > nh) { print "ok_ row has " nf " fields, the header has " nh ": " names; rows++; next }
      if (rows == 0) sets++
      rows++
      for (i = 1; i <= nh; i++) if (isok[i] && cell[i] != "t") print "ok_ cell is " cell[i] ": " name[i]
      next
    }
    {
      has = 0
      for (i = 1; i <= NF; i++) if ($i ~ /^ok_[A-Za-z0-9_]*$/) has = 1
      if (has) {
        nh = NF; inblock = 1; rows = 0; hp = 0; names = ""
        for (i = 1; i <= NF; i++) { isok[i] = ($i ~ /^ok_/); name[i] = $i; if (isok[i]) names = names " " $i }
      }
    }
    END {
      if (inblock) print "ok_ result set not closed by a row count (is psql footer off?): " names
      if (last != "END_OF_SCRIPT") print "script did not reach its last line (END_OF_SCRIPT missing)"
      print "@@SETS " sets + 0
    }
  ' "$1"
}

run() { "${psql_cmd[@]}" "$@"; }

status=0
dbs=()
cleanup() {
  [ "${CEM_KEEP_DB:-0}" = 1 ] && return
  for d in ${dbs[@]+"${dbs[@]}"}; do run -d postgres -c "DROP DATABASE IF EXISTS \"$d\"" >/dev/null 2>&1; done
}
trap cleanup EXIT

if [ -z "$template" ] && [ ! -f "$schema" ]; then echo "FAIL: schema file $schema not found"; exit 1; fi
tmp=$(mktemp -d)
for s in "${scripts[@]}"; do
  db="${prefix}_${s}_$$"
  dbs+=("$db")
  create="CREATE DATABASE \"$db\""
  [ -n "$template" ] && create="$create TEMPLATE \"$template\""
  if ! run -d postgres -v ON_ERROR_STOP=1 -c "$create" \
       -c "ALTER DATABASE \"$db\" SET timezone = 'UTC'" -c "ALTER DATABASE \"$db\" SET datestyle = 'ISO, MDY'" >/dev/null; then
    echo "FAIL $s: cannot create database $db"; status=1; continue
  fi
  sess=$(run -d "$db" -At -c "SELECT current_setting('timezone') || ' / ' || current_setting('datestyle')" 2>&1)
  if [ "$sess" != "UTC / ISO, MDY" ]; then
    echo "FAIL $s: session settings are '$sess', expected 'UTC / ISO, MDY'"; status=1; continue
  fi
  if [ -z "$template" ] && ! run -d "$db" -v ON_ERROR_STOP=1 -f - < "$schema" > "$tmp/schema.out" 2>&1; then
    echo "FAIL $s: schema did not apply"; tail -5 "$tmp/schema.out"; status=1; continue
  fi
  run -d "$db" -A -F "$fs" -P null=NULL -P footer=on -f - < "$here/$s.sql" > "$tmp/$s.out" 2>&1
  rc=$?
  result=$(check_output "$tmp/$s.out")
  sets=$(printf '%s\n' "$result" | sed -n 's/^@@SETS //p')
  problems=$(printf '%s\n' "$result" | grep -v '^@@SETS ')
  [ "$rc" -ne 0 ] && problems="psql exited with status $rc${problems:+
$problems}"
  if [ "${sets:-0}" -eq 0 ]; then
    problems="no result set with an ok_* column and a valid row in the output (script did not run?)${problems:+
$problems}"
  fi
  if [ -n "$problems" ]; then
    echo "FAIL $s"; printf '%s\n' "$problems" | sed 's/^/    /'; status=1
  else
    echo "ok   $s ($sets ok_* result sets)"
  fi
done
rm -rf "$tmp"
[ -n "$template" ] && echo "(databases were created from the migrated template $template; the schema file was not applied)"
[ $status -eq 0 ] && echo "ALL PASSED" || echo "FAILED"
exit $status
