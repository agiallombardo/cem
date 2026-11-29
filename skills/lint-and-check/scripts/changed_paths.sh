#!/usr/bin/env bash
# List (or lint) files changed in the work tree: staged, unstaged, and untracked,
# with deleted files and submodules left out. Paths are relative to the current
# directory, limited to it, and prefixed with "./" so that a filename starting
# with "-" can never be read as a tool flag.
#
# List mode:  bash changed_paths.sh [--base <ref>] [--ext <kind|regex>] [-z]
#   prints one path per line (NUL-separated with -z; without -z, paths that
#   contain a newline are skipped with a warning).
#   Exit 0 = list printed, 1 = nothing in scope, 2 = error.
#
# Run mode:   bash changed_paths.sh [--base <ref>] [--ext <kind|regex>] -- <tool> [args...]
#   runs `<tool> [args...] <paths...>` once, only if something is in scope, and
#   ALWAYS ends with one status line on stderr:
#     changed_paths: RAN <tool> on N file(s); exit=X     (exit code = the tool's)
#     changed_paths: NOT RUN - no files in scope          (exit 3)
#     changed_paths: NOT RUN - error: ...                 (exit 2, before running)
#   Read that line: tool exit codes overlap with these (tsc/pyright use 2/3).
#   Prefer run mode over piping into xargs, which drops this script's exit code.
#
#   --base <ref>  also include changes committed since merge-base(HEAD, <ref>),
#                 e.g. --base origin/main (fetch first if it may be stale).
#   --ext         eslint = .js/.jsx/.mjs/.cjs/.ts/.tsx/.mts/.cts,
#                 ruff = .py/.pyi/.ipynb, prettier = common Prettier types,
#                 or an ERE matched against the path.
set -uo pipefail
had_lc=${LC_ALL+1}; orig_lc=${LC_ALL-}
export LC_ALL=C   # byte-wise sort and regex; a non-UTF-8 name must not truncate the list

run=0 z=0 base="" ext=""
for a in "$@"; do [ "$a" = -- ] && { run=1; break; }; done   # so early errors print the NOT RUN line
die() {
  if [ "$run" = 1 ]; then echo "changed_paths: NOT RUN - error: $*" >&2; else echo "changed_paths: $*" >&2; fi
  exit 2
}

while [ $# -gt 0 ]; do
  case "$1" in
    --base) [ $# -ge 2 ] && [ -n "$2" ] || die "--base needs a ref"; base=$2; shift 2 ;;
    --ext)  [ $# -ge 2 ] && [ -n "$2" ] || die "--ext needs a value"; ext=$2; shift 2 ;;
    -z)     z=1; shift ;;
    --)     shift; run=1; [ $# -gt 0 ] || die "-- needs a tool command"; break ;;
    *)      die "unknown argument: $1" ;;
  esac
done

[ "$(git rev-parse --is-inside-work-tree 2>/dev/null)" = true ] || die "not inside a git work tree"

if [ -n "$base" ]; then
  case "$base" in -*) die "invalid --base ref: $base" ;; esac
  git rev-parse -q --verify "$base^{commit}" >/dev/null || die "unknown ref: $base"
  rev=$(git merge-base HEAD "$base" 2>/dev/null) || die "no merge-base between HEAD and $base"
elif git rev-parse -q --verify HEAD >/dev/null; then
  rev=HEAD
else
  rev=$(git hash-object -t tree /dev/null) || die "cannot compute empty tree"   # unborn repo
fi

case "$ext" in
  "")       re='' ;;
  eslint)   re='\.([cm]?[jt]sx?)$' ;;
  ruff)     re='\.(pyi?|ipynb)$' ;;
  prettier) re='\.([cm]?[jt]sx?|json|jsonc|json5|md|mdx|ya?ml|css|scss|less|html|vue|graphql|gql|hbs)$' ;;
  *)        re=$ext ;;
esac
if [ -n "$re" ]; then
  [[ x =~ $re ]]; [ $? -le 1 ] || die "invalid --ext regex: $re"
fi

tmp=$(mktemp -d) || die "mktemp failed"
trap 'rm -rf "$tmp"' EXIT

# NUL-separated end to end: git never C-quotes names with -z.
git diff -z --name-only --diff-filter=d --ignore-submodules=all --relative "$rev" -- >"$tmp/a" || die "git diff failed"
git ls-files -z --others --exclude-standard >"$tmp/b" || die "git ls-files failed"

paths=()
while IFS= read -r -d '' p; do
  case "$p" in */) continue ;; esac               # untracked nested repo shown as a dir
  [ -d "$p" ] && continue                          # any other directory (e.g. a submodule)
  if [ -n "$re" ] && ! [[ $p =~ $re ]]; then continue; fi
  if [ "$run" = 0 ] && [ "$z" = 0 ]; then
    case "$p" in *$'\n'*) echo "changed_paths: skipping path with newline (use -z)" >&2; continue ;; esac
  fi
  paths+=("./$p")
done < <(cat "$tmp/a" "$tmp/b" | sort -zu)

n=${#paths[@]}
if [ "$run" = 1 ]; then
  if [ "$n" -eq 0 ]; then echo "changed_paths: NOT RUN - no files in scope" >&2; exit 3; fi
  bytes=0; for p in "${paths[@]}"; do bytes=$((bytes + ${#p} + 1)); done
  [ "$bytes" -le 200000 ] || die "too many paths ($n); run the tool on the directory instead"
  command -v -- "$1" >/dev/null 2>&1 || die "tool not found: $1"
  ( if [ -n "$had_lc" ]; then export LC_ALL="$orig_lc"; else unset LC_ALL; fi; exec "$@" "${paths[@]}" ); rc=$?
  echo "changed_paths: RAN $1 on $n file(s); exit=$rc" >&2
  exit "$rc"
fi

[ "$n" -gt 0 ] || exit 1
if [ "$z" = 1 ]; then printf '%s\0' "${paths[@]}"; else printf '%s\n' "${paths[@]}"; fi
exit 0
