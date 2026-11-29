#!/usr/bin/env bash
# Print a git tree hash of the working tree: tracked + untracked, minus ignored files.
# The real index, the stash list, and the working tree are not touched (a private
# temporary index is used), and it works in a repo with no commits.
#
# Usage:  bash snapshot.sh            -> prints <tree-hash>; record it as the base
#         git diff <base> "$(bash snapshot.sh)"   -> what changed since the base
#
# Tool shells don't keep variables between calls, so record the printed hash
# itself, not a shell variable. Exit non-zero (and print nothing) on failure.
set -euo pipefail

[ "$(git rev-parse --is-inside-work-tree 2>/dev/null)" = true ] || { echo "snapshot: not inside a git work tree" >&2; exit 2; }
top=$(git rev-parse --show-toplevel)

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
idx="$tmp/index"                       # must not exist yet: git rejects an empty index file
real=$(git rev-parse --git-path index)
if [ -f "$real" ]; then cp "$real" "$idx"; fi

cd "$top"
# --sparse (git >= 2.34) keeps sparse checkouts from refusing out-of-cone paths.
help=$(GIT_INDEX_FILE="$idx" git add -h 2>&1 || true)   # `git add -h` exits 129
case "$help" in *sparse*) sparse=--sparse ;; *) sparse= ;; esac
GIT_INDEX_FILE="$idx" git add -A $sparse || {
  echo "snapshot: git add failed (common causes: an untracked nested git repo with no commits - add it to .git/info/exclude; or a sparse checkout on git < 2.34)" >&2; exit 1; }
hash=$(GIT_INDEX_FILE="$idx" git write-tree)
[ -n "$hash" ] || { echo "snapshot: write-tree produced no hash" >&2; exit 1; }
printf '%s\n' "$hash"
