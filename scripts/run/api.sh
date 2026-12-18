#!/bin/sh
# The API (plain HTTP: keep it behind a TLS proxy). PORT and CEM_HOST set the address.
# Runs from the source tree with the `python` on PATH; extra arguments are passed through.
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd)
export PYTHONPATH="$root/src${PYTHONPATH:+:$PYTHONPATH}"
exec python -m cem serve --host "${CEM_HOST:-0.0.0.0}" --port "${PORT:-8000}" "$@"
