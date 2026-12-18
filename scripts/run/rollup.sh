#!/bin/sh
# The daily rollup loop.
# Runs from the source tree with the `python` on PATH; extra arguments are passed through.
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/../.." && pwd)
export PYTHONPATH="$root/src${PYTHONPATH:+:$PYTHONPATH}"
exec python -m cem summary rollup --loop "$@"
