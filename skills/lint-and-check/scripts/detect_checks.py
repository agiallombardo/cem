#!/usr/bin/env python3
"""Inventory a repo's lint / format / type-check tooling WITHOUT running anything.

Usage: python3 -I detect_checks.py <repo-root> [--json]
Reads config files only (no subprocess, no project imports, no network) and
prints each check, its command, whether it is read-only or mutating, and
whether the tool looks installed locally. Exit code 0 if at least one check
was found, 2 if none were found or the root is not a directory, 1 on internal
error. Heuristic (regex / config presence): confirm against the real configs.

THREAT MODEL. The repo under inspection may be hostile. The detector must:
  - never execute anything and never read outside the root (symlinks resolved);
  - never crash or hang: file sizes, workspace counts, recursion and analysis
    work are bounded; multiline regexes use explicit space/tab classes, never \\s;
  - never print an injectable command: names must match a strict allowlist and
    are shell-quoted; command rows are built by us, not copied from the repo;
  - never let repo text forge output rows or carry invisible characters: every
    repo-derived string goes through esc() (control/format/surrogate/private/
    unassigned/line-separator characters are escaped).
RO is a claim about ORDINARY repos: "this invocation, as written, requests no
git-visible writes and no fetch, and terminates". It is NOT a claim that running
it on an untrusted repo is safe: linters execute repo config/plugins and package
managers honor repo config (.npmrc etc.). Anything indirect, forwarded, or
outside a small per-tool flag allowlist is UNKNOWN rather than modelled.
Quoting is analysed with POSIX sh semantics.
"""
import argparse
import itertools
import json
import posixpath
import re
import shlex
import shutil
import sys
import unicodedata
try:
    import tomllib
except ImportError:  # Python < 3.11: degrade to header regex
    tomllib = None
from pathlib import Path

MAX_BYTES = 1_000_000
MAX_WORKSPACES = 30
MAX_DEPTH = 10
MAX_SH = 20
MD2_DIRS, MD2_DEPTH = 2000, 10
MD2_SKIP = frozenset(("node_modules .git .venv dist build .next .turbo .nuxt .svelte-kit out coverage target venv "
                      ".tox __pycache__ .cache .mypy_cache .ruff_cache .pytest_cache").split())
MAX_WARN, MAX_ROWS, MAX_SCRIPT_ROWS, MAX_CI_ROWS = 50, 1000, 50, 30
CODE_EXT = (".js", ".cjs", ".mjs", ".ts", ".cts", ".mts")
RO, MUT, UNK = "RO", "MUTATING", "UNKNOWN"
ORDER = {RO: 0, UNK: 1, MUT: 2}
NOTICE = ("RO = requests no writes in a normal repo; on an untrusted repo, every command here runs repo code "
          "— get the user's OK first.")
SCRIPT_RE = re.compile(r"(lint(:.*)?|format(:.*)?|typecheck|type-check|check(:.*)?|tsc|prettier)")
SAFE_NAME_RE = re.compile(r"[\w@./:+-]+", re.ASCII)
CI_RE = re.compile(r"eslint|ruff|prettier|biome|lint|tsc|mypy|ui5lint|clippy|golangci", re.I)
TARGET_RE = re.compile(r"^(lint|check|fmt|format|typecheck)[ \t]*:", re.M)
ESC_CATS = frozenset(("Cc", "Cf", "Cs", "Co", "Cn", "Zl", "Zp"))
# Unicode default-ignorable code points (invisible whatever their category, e.g. U+034F, U+3164)
IGNORABLE_RE = re.compile("[\u00ad\u034f\u061c\u115f\u1160\u17b4\u17b5\u180b-\u180f\u200b-\u200f\u202a-\u202e"
                          "\u2060-\u206f\u3164\ufe00-\ufe0f\ufeff\uffa0\ufff0-\ufff8\U0001bca0-\U0001bca3"
                          "\U0001d173-\U0001d17a\U000e0000-\U000e0fff]")
TOML_HDR_RE = re.compile(r"^[ \t]*\[[ \t]*([\w.\-]+)[ \t]*\]", re.M)
ENV_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
REDIRECT_RE = re.compile(r"(?<![^ \t;|&])(?:2>&1|2>/dev/null|>/dev/null)(?=[ \t;|&]|$)")  # only after start/space/operator
GATE_BAD_RE = re.compile(r"[^A-Za-z0-9_@%+=:,./ \t'\"\-;|&*]")
GLOB_TOK_RE = re.compile(r"[\w:.-]+\*", re.ASCII)
IDENT_RE = re.compile(r"(?:\./)?(?:node_modules/\.bin|\.venv/bin)/([\w.-]+)", re.ASCII)
PY_RE = re.compile(r"python3?(\.\d+)?", re.ASCII)
YAML_KEY_RE = re.compile(r"""(?:"([^"]*)"|'([^']*)'|((?:[^:\s'"#]|:(?!\s|$))+))[ \t]*:(?:[ \t]|$)""")
INI_KEY_RE = re.compile(r"""["']?([^=\s"']+)""")
ENV_ALLOW = {"NODE_ENV", "CI", "FORCE_COLOR", "NO_COLOR", "TIMING", "ESLINT_USE_FLAT_CONFIG", "DEBUG"}
NOTES_MAX = 8  # notes kept per result (rest summarized)
MAX_WORK = 20000  # global analysis budget (units) for the whole Scan
MAX_SCRIPT_LEN = 4096  # longer script texts are UNKNOWN (bounds per-character analysis)
GLOB_CHARS = "*?[]{}"
MD_CFG_RE = re.compile(r"\.markdownlint(?:-cli2)?\.(?:jsonc?|ya?ml|cjs|mjs)")
MD_FIX_RE = re.compile(r"[\"']?fix[\"']?[ \t]*[:=][ \t]*true\b")
MD_FMT_RE = re.compile(r"[\"']?outputFormatters[\"']?[ \t]*:")
STYLE_CACHE_RE = re.compile(r"[\"']?cache[\"']?[ \t]*:[ \t]*true\b")
TS_EXT_RE = re.compile(r'"extends"[ \t]*:[ \t]*"([^"\n]{1,200})"')
TS_EXTKEY_RE = re.compile(r'"extends"')
TS_OPAQUE = "extends not analyzed; may write *.tsbuildinfo"
TS_WRITES_RE = re.compile(r'"(?:incremental|composite)"[ \t]*:[ \t]*true')
TS_SOLUTION_RE = re.compile(r'"files"[ \t]*:[ \t]*\[[ \t\r\n]*\]')
TS_REF_RE = re.compile(r'"path"[ \t]*:[ \t]*"([^"\n]{1,200})"')
NODE_MEM_RE = re.compile(r"NODE_OPTIONS=--max-old-space-size=[0-9]{1,6}")
PM_FILES = (".npmrc", ".yarnrc", ".yarnrc.yml", "bunfig.toml", "pnpm-workspace.yaml", ".corepack.env")
PM_KEYS_OK = frozenset(
    "registry save-exact save-prefix engine-strict fund audit progress loglevel auto-install-peers "
    "strict-peer-dependencies shamefully-hoist node-linker nodelinker enabletelemetry npmregistryserver "
    "lockfile package-lock legacy-peer-deps prefer-offline color".split())
PNPM_WS_OK = frozenset("packages catalog catalogs onlybuiltdependencies ignoredbuiltdependencies "
                       "neverbuiltdependencies allowbuilds".split())  # lowercased; install-time only
PM_SCOPE_RE = re.compile(r"@[\w.-]+:registry|//\S*:_authtoken")


def esc(value):
    """Escape characters that could forge output rows or hide content (Cc Cf Cs Co Cn Zl Zp)."""
    s = str(value)
    if s.isprintable() and not IGNORABLE_RE.search(s):
        return s
    out = []
    for ch in s:
        if unicodedata.category(ch) in ESC_CATS or IGNORABLE_RE.match(ch):
            c = ord(ch)
            out.append("\\x%02x" % c if c < 256 else "\\u%04x" % c if c < 0x10000 else "\\U%08x" % c)
        else:
            out.append(ch)
    return "".join(out)


def safe_name(name):
    return (isinstance(name, str) and SAFE_NAME_RE.fullmatch(name) is not None
            and not name.startswith("-") and name not in (".", ".."))


def safe_path(path):
    return safe_name(path) and all(
        safe_name(part) and "..." not in part and not part.endswith(".") for part in path.split("/"))


def q(x):
    return shlex.quote(x)


def worse(a, b):
    return a if ORDER[a] >= ORDER[b] else b


def glob_re(pat):
    """npm-run-all glob: `*` does not cross ':', `**` does."""
    return re.compile("".join(".*" if p == "**" else "[^:]*" if p == "*" else re.escape(p)
                              for p in re.split(r"(\*\*|\*)", pat)), re.DOTALL)


def kv_pairs(text):
    """(key, value) lowercased for every `key = value` line; sections and comments skipped."""
    for line in text.splitlines():
        k, eq, v = line.partition("=")
        if eq and k.strip()[:1] not in ("#", ";", "["):
            yield k.strip().lower(), v.strip().lower()


def pm_keys(text, yaml):
    """Loosely extract top-level config keys (ini key=value / yaml `key:` at column 0 / [sections])."""
    for line in text.splitlines():
        t = line.strip()
        if not t or t[0] in "#;":
            continue
        if yaml:
            if line[0] in " \t-":
                continue
            m = YAML_KEY_RE.match(line)
            g = next((x for x in m.groups() if x is not None), None) if m else None
            yield t if g is None else g
        elif t[0] == "[":
            yield t
        else:
            m = INI_KEY_RE.match(t)
            yield m.group(1) if m else t


# --------------------------------------------------------------------------
# Script classifier
# --------------------------------------------------------------------------

WRITER_CMDS = {"rm", "rmdir", "mv", "cp", "touch", "mkdir", "pre-commit", "lint-staged", "husky",
               "sort-package-json"}
GIT_WRITERS = {"add", "commit", "rm", "mv", "restore", "checkout", "reset", "clean", "stash"}
PM_NAMES = {"npm", "pnpm", "yarn", "bun"}
ORCH_ALL = {"run-s", "run-p", "npm-run-all", "npm-run-all2"}
ORCH_OPAQUE = {"turbo", "nx", "make", "just"}
ORCH_FLAGS = set("-s -p -c -l -n -r --silent --aggregate-output --print-label --print-name --continue-on-error "
                 "--race --sequential --parallel".split())
PM_FLAGS_OK = {"--silent", "-s", "--quiet", "-q", "--no-color", "--color", "--if-present", "--no-progress"}
UV_FLAGS_OK = {"--frozen", "--locked", "--offline", "--quiet", "-q", "--no-dev", "--no-python-downloads"}
WATCH = "long-running/watch"
NOT_ANALYZED = "shell syntax not analyzed"


def _spec(bools, vals):
    return frozenset(bools.split()), frozenset(vals.split())


# Per-tool read-only flag allowlists: (flags without a value, flags taking one value).
# Anything else is UNKNOWN. Writer flags (--fix*, --write*, --apply*, --unsafe*) are handled separately.
FLAGS = {
    "eslint": _spec("--quiet --cache --no-warn-ignored --fix-dry-run --report-unused-disable-directives "
                    "--no-error-on-unmatched-pattern --color --no-color --debug --stats --no-eslintrc --no-inline-config",
                    "--max-warnings --format -f --ext -c --config --print-config --ignore-path --ignore-pattern "
                    "--cache-location --env"),
    "prettier": _spec("--check -c --list-different -l --no-config --cache --ignore-unknown -u",
                      "--ignore-path --config --log-level --loglevel"),
    "biome": _spec("--error-on-warnings --changed --staged --no-errors-on-unmatched",
                   "--reporter --max-diagnostics --diagnostic-level --colors --config-path --since"),
    "ruff check": _spec("--no-fix --statistics --show-fixes --diff --quiet -q --exit-zero --no-cache "
                        "--respect-gitignore --force-exclude",
                        "--select --extend-select --ignore --extend-ignore --output-format --target-version "
                        "--line-length"),
    "ruff format": _spec("--check --diff --quiet", "--line-length --target-version"),
    "tsc": _spec("--noemit --pretty --skiplibcheck --incremental --listfiles --extendeddiagnostics",
                 "-p --project"),
    "mypy": _spec("--strict --no-incremental --ignore-missing-imports --show-error-codes --pretty "
                  "--no-error-summary", "--python-version -p --package -m --module --follow-imports"),
    "pyright": _spec("--outputjson --warnings --stats", "--project -p --level --pythonversion"),
    "flake8": _spec("--count --statistics -q --quiet --show-source --exit-zero",
                    "--max-line-length --select --ignore --extend-ignore --extend-select --format "
                    "--max-complexity"),
    "pylint": _spec("-E --errors-only --exit-zero", "--disable --enable -j --jobs"),
    "svelte-check": _spec("--fail-on-warnings", "--tsconfig --threshold --workspace"),
    "stylelint": _spec("--quiet -q --allow-empty-input --no-color --color --report-needless-disables --cache",
                       "--formatter -f --max-warnings --ignore-path"),
    "markdownlint": _spec("--dot --json -j", "--ignore -i"),
    "shellcheck": _spec("-x --external-sources --check-sourced -a",
                        "--shell -s --severity -S --format -f --exclude -e --include -i"),
    "ui5lint": _spec("--details --quiet", "--format --config --ui5-config"),
    "black": _spec("--check --diff -q --quiet --color --no-color", "--line-length -l --target-version -t --config"),
    "isort": _spec("--check-only --check --diff -c -q --quiet", "--profile --settings-path --settings "
                   "--line-length -l"),
}
# Config-path flags (custom config files are never analyzed) -> UNKNOWN with a dedicated note.
CFG_TOOLS = frozenset("pylint flake8 mypy markdownlint markdownlint-cli2 stylelint".split())
CFG_FLAGS = frozenset("--rcfile --config --append-config --config-file -c --config-basedir".split())
FLAGS["vue-tsc"] = FLAGS["tsc"]
FLAGS["markdownlint-cli2"] = FLAGS["markdownlint"]


def is_writer_flag(tok):
    low = tok.lower()
    if low == "--fix-dry-run":
        return False
    return low.startswith(("--fix", "--write", "--apply", "--unsafe")) or low in ("--add-noqa", "--unsafe-fixes")


def flag_effect(tok):
    """(mode, note) contributed by one argument token (writers and watchers only)."""
    if is_writer_flag(tok):
        return MUT, ""
    if tok.lower().startswith("--watch"):
        return UNK, WATCH
    return RO, ""


def flags_ok(args, spec, fold=False):
    """Return None when every flag in `args` is on the allowlist, else the offending token.
    Positional arguments (paths) are fine; writer flags are skipped (reported MUTATING elsewhere)."""
    bools, vals = spec
    i = 0
    while i < len(args):
        a = args[i]
        i += 1
        if not a.startswith("-") or a == "-" or is_writer_flag(a):
            continue
        name, eq, _ = a.partition("=")
        if fold:
            name = name.lower()
        if name in vals:
            if not eq:
                if i >= len(args) or args[i].startswith("-"):
                    return a
                i += 1
        elif name not in bools or eq:
            return a
    return None


def split_segments(text):
    """Split on && || ; | & and newlines, outside of quotes."""
    segs, cur, quote, i, n = [], [], None, 0, len(text)
    while i < n:
        c = text[i]
        if quote:
            cur.append(c)
            if c == quote:
                quote = None
        elif c in "'\"":
            quote = c
            cur.append(c)
        elif c in ";\n|&":
            segs.append("".join(cur))
            cur = []
        else:
            cur.append(c)
        i += 1
    segs.append("".join(cur))
    return [x for x in segs if x.strip()]


def gate(text):
    """Strict charset gate, quote-aware. Returns text with the allowed redirects removed (outside quotes),
    or None when any other shell syntax is present (comments, continuations, expansions, unquoted
    globs-other-than-*, newlines, ...). Inside single quotes any printable ASCII is literal; inside double
    quotes the same except $ ` and backslash. Control characters and non-ASCII are rejected everywhere."""
    out, i, n, quote = [], 0, len(text), None
    while i < n:
        c = text[i]
        if quote:
            if not (" " <= c <= "~") and c != "\t":
                return None
            if c == quote:
                quote = None
            elif quote == '"' and c in "$`\\":
                return None
            out.append(c)
            i += 1
            continue
        m = REDIRECT_RE.match(text, i)
        if m:
            out.append(" ")
            i = m.end()
            continue
        if c in "'\"":
            quote = c
        elif c == "&":
            if text[i:i + 2] != "&&":
                return None
            out.append("&&")
            i += 2
            continue
        elif GATE_BAD_RE.match(c):
            return None
        out.append(c)
        i += 1
    return None if quote else "".join(out)


class Glob(str):
    """A token that contained an unquoted `*` (the shell would expand it)."""


def tokenize(seg):
    """Shell-like word split for text that already passed gate(): quotes group, no escapes/expansions.
    Tokens with an unquoted `*` are returned as Glob. None when a quote is unterminated."""
    toks, cur, has, star, quote = [], [], False, False, None
    for c in seg:
        if quote:
            if c == quote:
                quote = None
            else:
                cur.append(c)
        elif c in "'\"":
            quote, has = c, True
        elif c in " \t":
            if has:
                toks.append((Glob if star else str)("".join(cur)))
                cur, has, star = [], False, False
        else:
            star = star or c == "*"
            cur.append(c)
            has = True
    if quote:
        return None
    if has:
        toks.append((Glob if star else str)("".join(cur)))
    return toks


def ident(tok):
    """Tool name for a command token; path-qualified only as node_modules/.bin/X or .venv/bin/X."""
    if "/" not in tok:
        return tok
    m = IDENT_RE.fullmatch(tok)
    if m and m.group(1) not in (".", ".."):
        return m.group(1)
    return None


def first_positional(args):
    for a in args:
        if not a.startswith("-"):
            return a
    return None


class Budget:
    """Analysis work counter shared by every Classifier of one Scan (global time bound)."""

    def __init__(self, limit=MAX_WORK):
        self.limit, self.used, self.exhausted = limit, 0, False

    def charge(self, n=1):
        self.used += n
        if self.used > self.limit:
            self.exhausted = True
        return not self.exhausted


BUDGET_NOTE = "analysis work budget exceeded"


class Classifier:
    """Classifies npm-style script text as RO / MUTATING / UNKNOWN. Never executes anything.
    Fails closed: only text passing the strict charset gate is analyzed. `ruff_fix`: repo ruff config sets
    fix/extend (bare `ruff check` is UNKNOWN). `tool_unk`: {tool: note} for tools whose config writes files.
    `tool_notes`: {tool: note} appended to RO results. `ts_probe(project|None)` -> (bad, tsBuildInfoFile, writes)."""

    def __init__(self, scripts=None, ruff_fix=False, tool_unk=None, budget=None, tool_notes=None, ts_probe=None):
        self.scripts = scripts if isinstance(scripts, dict) else {}
        self.ruff_fix = ruff_fix
        self.tool_unk = tool_unk or {}
        self.tool_notes = tool_notes or {}
        self.ts_probe = ts_probe
        self.budget = budget if budget is not None else Budget()
        self.cache = {}
        self.globs = {}
        self.ts_memo = {}

    @property
    def exhausted(self):
        return self.budget.exhausted

    # -- public ----------------------------------------------------------
    def text(self, text, depth=0, stack=frozenset()):
        if not isinstance(text, str):
            return UNK, ["script is not a string"]
        if self.budget.exhausted:
            return UNK, [BUDGET_NOTE]
        if len(text) > MAX_SCRIPT_LEN:
            return UNK, ["script too long to analyze"]
        if not self.budget.charge(len(text) // 256):
            return UNK, [BUDGET_NOTE]
        try:
            t = gate(text)
            if t is None:
                return UNK, [NOT_ANALYZED]
            segs = split_segments(t)
            if not segs:
                return UNK, ["empty script"]
            mode, notes = RO, []
            for seg in segs:
                m, n = self._segment(seg, depth, stack)
                mode = worse(mode, m)
                notes.extend(n)
            return mode, dedupe(notes)
        except RecursionError:
            return UNK, ["script nesting too deep"]

    def named(self, name, depth=0, stack=frozenset()):
        if depth > MAX_DEPTH:
            return UNK, ["script nesting too deep"]
        if name not in self.scripts:
            return UNK, ["unresolved script " + esc(name)]
        if name in stack:
            return UNK, ["script cycle at " + esc(name)]
        if name in self.cache:
            mode, notes = self.cache[name]
            if not self.budget.charge(len(notes) + 1):
                return UNK, [BUDGET_NOTE]
            return mode, list(notes)
        stack = stack | {name}
        mode, notes = self.text(self.scripts[name], depth + 1, stack)
        for kind in ("pre", "post"):
            hook = kind + name
            if hook in self.scripts:
                m, n = self.text(self.scripts[hook], depth + 1, stack | {hook})
                mode = worse(mode, m)
                notes.append("also runs " + esc(hook))
                notes.extend(n)
        notes = dedupe(notes)
        self.cache[name] = (mode, notes)
        return mode, list(notes)

    # -- internals ---------------------------------------------------------
    def _segment(self, seg, depth, stack):
        if not self.budget.charge():
            return UNK, [BUDGET_NOTE]
        toks = tokenize(seg)
        if toks is None:
            return UNK, ["unparseable command"]
        if not toks:
            return RO, []
        for t in toks:
            if isinstance(t, Glob) and not GLOB_TOK_RE.fullmatch(t):
                return UNK, [NOT_ANALYZED]
            if t.startswith("-") and any(c in t for c in GLOB_CHARS):
                return UNK, [NOT_ANALYZED]
        mode, notes = self._dispatch(toks, depth, stack)
        for t in toks:
            m, n = flag_effect(t)
            mode = worse(mode, m)
            if n:
                notes.append(n)
        return mode, dedupe(notes)

    def _dispatch(self, toks, depth, stack):
        if depth > MAX_DEPTH:
            return UNK, ["script nesting too deep"]
        i, n = 0, len(toks)
        while i < n:
            t = toks[i]
            if ENV_RE.match(t):
                if t.split("=", 1)[0] not in ENV_ALLOW and not NODE_MEM_RE.fullmatch(t):
                    return UNK, ["environment variable prefix " + esc(t.split("=", 1)[0])]
                i += 1
                continue
            base = ident(t)
            if base is None:
                return UNK, ["path-qualified command " + esc(t)]
            if base in ("cross-env", "env", "time", "command"):
                i += 1
                if i < n and toks[i].startswith("-"):
                    return UNK, [esc(base) + " with options"]
            elif base in ("bunx", "uvx"):
                return UNK, [esc(base) + " may download packages"]
            elif base == "npx":
                j, seen = i + 1, False
                while j < n and toks[j].startswith("-"):
                    a = toks[j]
                    if a == "--no-install":
                        seen = True
                    elif a == "--":
                        j += 1
                        break
                    else:
                        return UNK, ["npx flag " + esc(a)]
                    j += 1
                if not seen:
                    return UNK, ["npx may download; use --no-install"]
                i = j
            elif base == "uv" and toks[i + 1:i + 2] == ["run"]:
                j, seen = i + 2, set()
                while j < n and toks[j].startswith("-"):
                    a = toks[j]
                    if a == "--":
                        j += 1
                        break
                    if a not in UV_FLAGS_OK and a != "--no-sync":
                        return UNK, ["uv run flag " + esc(a)]
                    seen.add(a)
                    j += 1
                if not (seen & {"--frozen", "--locked"} and "--no-sync" in seen
                        and seen & {"--offline", "--no-python-downloads"}):
                    return UNK, ["uv may sync/download; use --frozen --no-sync --offline"]
                i = j
            elif PY_RE.fullmatch(base) and "-m" in toks[i + 1:i + 3]:
                if toks[i + 1:i + 3] in (["-I", "-m"], ["-P", "-m"]) and i + 3 < n:
                    i += 3
                else:
                    return UNK, ["python -m may import repo modules shadowing the tool; use python -I -m"]
            elif base in PM_NAMES:
                return self._pm(base, toks[i + 1:], depth, stack)
            else:
                break
        if i >= n:
            return UNK, ["no command"]
        return self._tool(toks[i:], depth, stack)

    def _pm(self, pm, args, depth, stack):
        j = 0
        while j < len(args) and args[j].startswith("-"):
            if args[j] not in PM_FLAGS_OK:
                return UNK, ["package-manager flag " + esc(args[j])]
            j += 1
        if j >= len(args):
            return UNK, ["bare package-manager command"]
        sub, rest = args[j], args[j + 1:]
        if sub in ("run", "run-script"):
            k = 0
            while k < len(rest) and rest[k] in PM_FLAGS_OK:
                k += 1
            if k >= len(rest) or rest[k].startswith("-"):
                return UNK, ["no script named, or package-manager flag " + esc(rest[k] if k < len(rest) else "")]
            if len(rest) > k + 1:
                return UNK, ["forwards args to the script"]
            if not safe_name(rest[k]) or rest[k].startswith("/"):
                return UNK, ["script selector " + esc(rest[k]) + " (regex/glob/unsafe name)"]
            return self.named(rest[k], depth, stack)
        if sub in ("exec", "x") and pm != "bun":
            k, seen = 0, False
            while k < len(rest) and rest[k].startswith("-"):
                a = rest[k]
                if a == "--":
                    k += 1
                    break
                if a in ("--no", "--no-install"):
                    seen = True
                elif a not in PM_FLAGS_OK:
                    return UNK, ["package-manager flag " + esc(a)]
                k += 1
            if pm == "npm" and not seen:
                return UNK, ["npm exec may download; use --no"]
            if k >= len(rest):
                return UNK, ["no command"]
            return self._dispatch(rest[k:], depth + 1, stack)
        if pm in ("yarn", "pnpm") and ":" in sub and safe_name(sub):  # cannot be a pm builtin: script shorthand
            if rest:
                return UNK, ["forwards args to the script"]
            return self.named(sub, depth, stack)
        return UNK, ["package-manager command " + esc(sub) + " not analyzed (shorthand, builtin or lifecycle)"]

    def _resolve_names(self, names, depth, stack):
        mode, notes = RO, []
        for name in names:
            if "*" in name:
                if not GLOB_TOK_RE.fullmatch(name):
                    return UNK, [NOT_ANALYZED]
                if name not in self.globs:
                    if not self.budget.charge(len(self.scripts) + 1):
                        return UNK, [BUDGET_NOTE]
                    rx = glob_re(name)
                    found = sorted(s for s in self.scripts if rx.fullmatch(s))
                    self.globs[name] = (found, frozenset(found))
                matches, mset = self.globs[name]
                if not matches:
                    return UNK, ["no scripts match " + esc(name)]
                if not stack.isdisjoint(mset):
                    return UNK, ["glob " + esc(name) + " matches a script already running (cycle)"]
                if not self.budget.charge(len(matches)):
                    return UNK, [BUDGET_NOTE]
            elif safe_name(name):
                matches = [name]
            else:
                return UNK, ["unsafe script name " + esc(name)]
            for s in matches:
                m, nn = self.named(s, depth, stack)
                mode = worse(mode, m)
                notes.extend(nn)
                if not self.budget.charge(len(nn)):
                    return UNK, [BUDGET_NOTE]
        if not names:
            return UNK, ["no script names found"]
        return mode, dedupe(notes)

    def _orchestrator(self, args, depth, stack):
        names, k = [], 0
        while k < len(args):
            a = args[k]
            if a == "--max-parallel":
                k += 1
                if k >= len(args) or not args[k].isdigit():
                    return UNK, ["--max-parallel needs a number"]
            elif a.startswith("-"):
                if a not in ORCH_FLAGS:
                    return UNK, ["orchestrator flag " + esc(a)]
            else:
                names.append(a)
            k += 1
        return self._resolve_names(names, depth, stack)

    @staticmethod
    def _allow(key, args, fold=False):
        bad = flags_ok(args, FLAGS[key], fold)
        if bad and bad.partition("=")[0] in CFG_FLAGS and key in CFG_TOOLS:
            return UNK, ["custom config not analyzed"]
        return (UNK, ["flag not on the read-only allowlist: " + esc(bad)]) if bad else (RO, [])

    def _tool(self, toks, depth, stack):
        mode, notes = self._tool0(toks, depth, stack)
        extra = self.tool_notes.get(ident(toks[0]))
        return (mode, notes + [extra]) if mode == RO and extra else (mode, notes)

    @staticmethod
    def _flag_value(args, names, fold=False):
        """Value of the last `--flag X` / `--flag=X` among `names` (None when absent)."""
        val, i = None, 0
        while i < len(args):
            n, eq, v = args[i].partition("=")
            if (n.lower() if fold else n) in names:
                if eq:
                    val = v
                elif i + 1 < len(args):
                    val, i = args[i + 1], i + 1
            i += 1
        return val

    def _tsc_probe(self, project):
        if self.ts_probe is None:
            return RO, []
        if project not in self.ts_memo:
            if not self.budget.charge(100):
                return UNK, [BUDGET_NOTE]
            self.ts_memo[project] = self.ts_probe(project)
        bad, tbi, writes, opaque = self.ts_memo[project]
        if bad or tbi:
            return UNK, ["tsconfig not analyzable or sets tsBuildInfoFile (writes a file)"]
        return RO, (["tsconfig sets incremental/composite: writes *.tsbuildinfo"] if writes else []) + (
            [TS_OPAQUE] if opaque else [])

    def _tool0(self, toks, depth, stack):
        name = ident(toks[0])
        args = toks[1:]
        low = [a.lower() for a in args]
        if name is None:
            return UNK, ["path-qualified command " + esc(toks[0])]
        if name in ("", ".", ".."):
            return UNK, ["invalid command token"]
        if name in self.tool_unk:
            return UNK, [self.tool_unk[name]]
        if name in ORCH_ALL:
            return self._orchestrator(args, depth, stack)
        if any(isinstance(a, Glob) for a in args):
            return UNK, [NOT_ANALYZED]
        if name in WRITER_CMDS:
            return MUT, ["writes files: " + esc(name)]
        if name == "git":
            return (MUT, ["git " + esc(first_positional(args) or "")]) if first_positional(args) in GIT_WRITERS \
                else (UNK, ["git command"])
        if name in ORCH_OPAQUE:
            return UNK, ["task runner not analyzed"]
        if name in ("tsc", "vue-tsc"):
            if "-w" in low:
                return UNK, [WATCH]
            if "--noemit" not in low or any(a == "--noemit" and low[i + 1:i + 2] == ["false"]
                                            for i, a in enumerate(low)):
                return UNK, ["no --noEmit (or --noEmit false); may emit files"]
            mode, notes = self._allow(name, args, fold=True)
            if mode == RO:
                project = self._flag_value(args, ("-p", "--project"), fold=True)
                m2, n2 = self._tsc_probe(project)
                mode, notes = worse(mode, m2), notes + n2
            return mode, notes + (["--incremental writes *.tsbuildinfo"] if "--incremental" in low else [])
        if name == "eslint":
            mode, notes = self._allow(name, args)
            loc = self._flag_value(args, ("--cache-location",))
            if mode == RO and loc is not None:
                norm = posixpath.normpath(loc)
                if norm.startswith(("/", "..")) or not (norm.startswith("node_modules/")
                                                        or posixpath.basename(norm) == ".eslintcache"):
                    return UNK, ["eslint --cache-location writes outside node_modules/.eslintcache"]
                notes = notes + ["writes " + esc(norm)] if not norm.startswith("node_modules/") else notes
            elif mode == RO and "--cache" in args:
                notes = notes + ["writes .eslintcache"]
            return mode, notes
        if name == "stylelint":
            mode, notes = self._allow(name, args)
            return mode, notes + (["writes .stylelintcache"] if mode == RO and "--cache" in args else [])
        if name == "prettier":
            if any(a.startswith("--write") or (re.fullmatch(r"-[a-z]+", a) and "w" in a) for a in low):
                return MUT, []
            if not any(a in ("--check", "-c", "--list-different", "-l") for a in args):
                return UNK, ["prettier without --check"]
            return self._allow(name, args)
        if name == "biome":
            if args[:1] and args[0] in ("check", "lint", "ci", "format"):
                return self._allow(name, args[1:])
            return UNK, ["biome subcommand " + esc(args[0] if args else "")]
        if name == "ruff":
            sub, rest = (args[0] if args else ""), args[1:]
            if sub == "check":
                mode, notes = self._allow("ruff check", rest)
                if mode == RO and self.ruff_fix and "--no-fix" not in rest:
                    return UNK, ["ruff config sets fix/extend; add --no-fix"]
                return mode, notes
            if sub == "format":
                if "--check" not in rest and "--diff" not in rest:
                    return MUT, ["ruff format rewrites files"]
                return self._allow("ruff format", rest)
            return UNK, ["ruff subcommand " + esc(sub)]
        if name in ("black", "isort"):
            if not any(a in ("--check", "--check-only", "--diff", "-c") for a in args):
                return MUT, [name + " rewrites files"]
            return self._allow(name, args)
        if name in ("markdownlint", "markdownlint-cli2") and "-f" in args:
            return MUT, ["markdownlint -f fixes files"]
        if name in FLAGS:
            return self._allow(name, args)
        if name == "autopep8":
            return (MUT, ["autopep8 -i rewrites files"]) if ("-i" in low or "--in-place" in low) else (UNK, [])
        if name == "cargo":
            if first_positional(args) == "fmt":
                return (UNK, []) if "--check" in low else (MUT, ["cargo fmt rewrites files"])
            return UNK, ["cargo command"]
        if name == "dprint":
            return (MUT, ["dprint fmt rewrites files"]) if first_positional(args) == "fmt" else (UNK, [])
        if name == "gofmt":
            return (MUT, ["gofmt -w rewrites files"]) if any(re.fullmatch(r"-w(=true)?", a) for a in low) else (UNK, [])
        if name == "go":
            return (MUT, ["go fmt rewrites files"]) if first_positional(args) == "fmt" else (UNK, ["go command"])
        if name == "vitest":
            return UNK, ([] if "run" in low or "--run" in low else [WATCH])
        if name == "next":
            return (UNK, [WATCH]) if first_positional(args) == "dev" else (UNK, [])
        if name == "vite":
            return (UNK, [WATCH]) if first_positional(args) in (None, "dev", "serve", "preview") else (UNK, [])
        if name in ("nodemon", "tsc-watch", "webpack-dev-server"):
            return UNK, [WATCH]
        return UNK, ["unrecognized command " + esc(name)]


def dedupe(items):
    """Order-preserving O(n) dedupe, capped at NOTES_MAX notes (+ a count of the rest)."""
    out = list(dict.fromkeys(items))
    return out if len(out) <= NOTES_MAX else out[:NOTES_MAX] + ["+%d more" % (len(out) - NOTES_MAX)]


# --------------------------------------------------------------------------
# Scanner
# --------------------------------------------------------------------------

class Scan:
    def __init__(self, root):
        self.root = root
        self.rroot = root.resolve()
        self.dirs = [root]
        self.checks = []
        self.warnings = []
        self._wset = set()
        self._wover = 0
        self.no_toml_warned = False
        self._unsafe = None
        self._notes = None
        self._pm = {}
        self._pmb = {}
        self._ts = {}
        self._md = {}
        self._st = {}
        self._nmd = None
        self.budget = Budget()

    def add(self, eco, name, command, mode, installed, source, notes="", pm=None):
        """`pm`: directory whose package-manager config applies to this row (npx / npm run rows)."""
        bad = ""
        if pm is not None:
            if pm not in self._pmb:
                self._pmb[pm] = self.pm_bad(pm)
            bad = self._pmb[pm]
        if bad:
            mode = worse(mode, UNK)
            notes = "; ".join(filter(None, [notes, "repo package-manager config (" + bad + ") not allowlisted"]))
        if len(self.checks) >= MAX_ROWS:
            self.warn(f"more than {MAX_ROWS} checks found; the rest are omitted")
            return
        self.checks.append({"ecosystem": eco, "name": esc(name), "command": command, "mode": mode,
                            "installed": installed, "source": esc(source), "notes": esc(notes)})

    def warn(self, msg):
        msg = esc(msg)
        if msg in self._wset:
            return
        self._wset.add(msg)
        if len(self.warnings) < MAX_WARN:
            self.warnings.append(msg)
        else:
            self._wover += 1

    def inside(self, p):
        try:
            p.resolve().relative_to(self.rroot)
            return True
        except (OSError, ValueError, RuntimeError):
            return False

    def has(self, base, name):
        p = base / name
        try:
            return p.is_file() and self.inside(p)
        except OSError:
            return False

    def glob(self, base, pattern):
        try:
            return sorted(p for p in base.glob(pattern) if p.is_file() and self.inside(p))
        except (OSError, ValueError):
            return []

    def rel(self, p):
        try:
            return p.relative_to(self.root).as_posix()
        except ValueError:
            return p.name

    def read(self, p):
        try:
            if not p.is_file() or not self.inside(p):
                return None
            if p.stat().st_size > MAX_BYTES:
                self.warn(f"{self.rel(p)}: skipped (larger than 1 MB)")
                return None
            return p.read_text(encoding="utf-8-sig", errors="replace")
        except OSError:
            return None

    def read_json(self, p):
        text = self.read(p)
        if text is None:
            return None
        try:
            data = json.loads(text)
            return data if isinstance(data, dict) else None
        except (ValueError, RecursionError):
            self.warn(f"{self.rel(p)}: could not parse JSON; skipped")
            return None

    def pm_bad(self, base):
        """'file: key' if a package-manager config in root or `base` has a key outside PM_KEYS_OK, else ''."""
        for d in dict.fromkeys((self.root, base)):
            for fname in PM_FILES:
                p = d / fname
                if p not in self._pm:
                    self._pm[p] = self._pm_file(p)
                if self._pm[p]:
                    return self._pm[p]
        return ""

    def _pm_file(self, p):
        text = self.read(p)
        if text is None:
            return ""
        yaml = p.suffix in (".yml", ".yaml")
        for k in pm_keys(text, yaml):
            kl = k.lower()
            if p.name == "pnpm-workspace.yaml" and kl in PNPM_WS_OK:
                continue
            if kl in PM_KEYS_OK or PM_SCOPE_RE.fullmatch(kl):
                if kl.startswith("//"):
                    self.warn(f"{self.rel(p)}: auth token in repo")
                continue
            self.warn(f"{self.rel(p)}: key {k[:60]!r} is outside the package-manager config allowlist; "
                      "package-manager rows reported UNKNOWN")
            return f"{self.rel(p)}: {k[:60]}"
        return ""

    def unsafe(self):
        """{tool: note} for tools whose repo config makes them write files (ruff fix/extend, mypy reports,
        flake8 output-file, tsc tsBuildInfoFile). Scans root + scanned workspaces."""
        if self._unsafe is None:
            u = {}
            for d in self.dirs:
                memo = {}

                def rd(n, d=d, memo=memo):
                    if n not in memo:
                        memo[n] = self.read(d / n) or ""
                    return memo[n]

                def pairs(*names):
                    for n in names:
                        for k, v in kv_pairs(rd(n)):
                            yield k.rsplit(".", 1)[-1].strip("\"' \t").replace("-", "_"), v
                for k, v in pairs("ruff.toml", ".ruff.toml", "pyproject.toml"):
                    if k == "extend" or (k in ("fix", "fix_only") and not v.startswith("false")):
                        u["ruff"] = "ruff config sets fix/extend"
                for k, _ in pairs("mypy.ini", ".mypy.ini", "setup.cfg", "pyproject.toml", "tox.ini"):
                    if k == "junit_xml" or k.endswith("_report"):
                        u["mypy"] = "mypy config writes reports (junit_xml / *_report)"
                for k, _ in pairs(".flake8", "setup.cfg", "tox.ini"):
                    if k == "output_file":
                        u["flake8"] = "flake8 config sets output-file"
                if "tsbuildinfofile" in rd("tsconfig.json").lower():
                    u["tsc"] = u["vue-tsc"] = "tsconfig sets tsBuildInfoFile (writes a file)"
                fix, fmt, code = self.md_cfg(d)
                if fix or fmt or code:
                    u["markdownlint"] = u["markdownlint-cli2"] = (
                        "markdownlint config sets fix / outputFormatters or is code (may write files)")
                if self.style_cfg(d)[1] or self.style_cfg(d)[3]:
                    u["stylelint"] = "stylelint config sets fix or is code (may write files)"
                if self.pylint_writes(rd):
                    u["pylint"] = "pylint config writes output (output / output-format with a file)"
            if "markdownlint-cli2" not in u and self.nested_md2():
                u["markdownlint-cli2"] = self.nested_md2()
            self._unsafe = u
        return self._unsafe

    def md_wanted(self):
        """True if a markdownlint config exists at the root or any scanned package.json script uses cli2."""
        if self.glob(self.root, ".markdownlint*"):
            return True
        for d in self.dirs:
            sc = (self.read_json(d / "package.json") or {}).get("scripts")
            if isinstance(sc, dict) and any(isinstance(v, str) and "markdownlint-cli2" in v for v in sc.values()):
                return True
        return False

    def nested_md2(self):
        """Reason string when a .markdownlint-cli2.* exists below the root (cli2 reads them per directory),
        or the bounded search was cut short; '' otherwise."""
        if self._nmd is None:
            self._nmd, todo, n = "", [(self.root, 0)], 0
            if not self.md_wanted():
                todo = []
            while todo and not self._nmd:
                d, depth = todo.pop()
                n += 1
                if n > MD2_DIRS:
                    self._nmd = "nested config search truncated"
                    break
                try:
                    for p in itertools.islice(d.iterdir(), 5000):
                        if d != self.root and p.name.startswith(".markdownlint-cli2."):
                            self._nmd = "nested config not analyzed"
                        elif p.is_dir() and not p.is_symlink() and p.name not in MD2_SKIP:
                            if depth < MD2_DEPTH:
                                todo.append((p, depth + 1))
                            else:
                                self._nmd = "nested config search truncated"
                except OSError:
                    pass
        return self._nmd

    def md_cfg(self, d):
        """(fix, outputFormatters, code) for markdownlint config files in dir `d`."""
        if d not in self._md:
            fix = fmt = code = False
            for p in self.glob(d, ".markdownlint*"):
                if not MD_CFG_RE.fullmatch(p.name):
                    continue
                text = self.read(p) or ""
                code = code or p.suffix in (".cjs", ".mjs")
                fix = fix or MD_FIX_RE.search(text) is not None
                fmt = fmt or MD_FMT_RE.search(text) is not None
            self._md[d] = (fix, fmt, code)
        return self._md[d]

    def pylint_writes(self, rd):
        """True when a pylint config sets `output`, or an `output-format` that contains ':' (writes a file) or
        whose value is not fully visible on one line (array, empty, multi-line string, INI continuation)."""
        for n in ("pyproject.toml", "setup.cfg", "tox.ini", ".pylintrc", "pylintrc", "pylintrc.toml", ".pylintrc.toml"):
            any_sec = n in (".pylintrc", "pylintrc")
            lines, sec = rd(n).splitlines(), ""
            for i, line in enumerate(lines):
                t = line.strip()
                if t.startswith("["):
                    sec = t.strip("[] \t").replace(" ", "").lower()
                    continue
                k, eq, v = t.partition("=")
                if not eq or t[0] in "#;":
                    continue
                if not (any_sec or sec.startswith(("tool.pylint", "pylint", "tool:pylint"))):
                    continue
                k, v = k.strip().strip("\"'").lower().rsplit(".", 1)[-1].replace("-", "_"), v.strip()
                cont = not n.endswith(".toml") and i + 1 < len(lines) and lines[i + 1][:1] in (" ", "\t") \
                    and lines[i + 1].strip()[:1] not in ("", "#", ";")
                if k == "output" or (k == "output_format" and (":" in v or not v or v[0] == "[" or cont
                                                              or v.startswith(('"""', "'''")))):
                    return True
        return False

    def tool_notes(self):
        """{tool: note} for RO invocations whose repo config writes a cache file."""
        if self._notes is None:
            n = {}
            for d in self.dirs:
                if self.style_cfg(d)[2]:
                    n["stylelint"] = "config cache: true writes .stylelintcache"
            self._notes = n
        return self._notes

    def style_cfg(self, d):
        """(config sources, fix, cache, code) for stylelint config in dir `d`: .stylelintrc*, stylelint.config.*
        and the package.json "stylelint" key. Code configs (js/ts) are never analyzed."""
        if d not in self._st:
            srcs = self.glob(d, ".stylelintrc*") + self.glob(d, "stylelint.config.*")
            fix = cache = False
            code = any(p.suffix in CODE_EXT for p in srcs)
            for p in srcs:
                text = self.read(p) or ""
                fix, cache = fix or MD_FIX_RE.search(text) is not None, cache or STYLE_CACHE_RE.search(text) is not None
            pkg = self.read_json(d / "package.json") if self.has(d, "package.json") else None
            if pkg and "stylelint" in pkg:
                cfg = pkg["stylelint"]
                srcs.append(d / "package.json")
                code = code or not isinstance(cfg, dict)
                if isinstance(cfg, dict):
                    fix, cache = fix or ("fix" in cfg and cfg["fix"] is not False), cache or cfg.get("cache") is True
            self._st[d] = (srcs, fix, cache, code)
        return self._st[d]

    def ts_info(self, base, project):
        """(bad, tsBuildInfoFile set, writes *.tsbuildinfo, extends not analyzed) for tsconfig `project`
        (None = tsconfig.json) relative to `base`; a directory means <dir>/tsconfig.json. Follows ONE level
        of a relative `extends` (resolved against the config FILE's directory); anything else is opaque.
        Reads stay inside the root."""
        key = (base, project)
        if key not in self._ts:
            self._ts[key] = self._ts_info(base, project)
        return self._ts[key]

    def _tsconfig(self, base, rel):
        """(path of the config file relative to base, its text), or None if missing/unreadable/outside root."""
        if "\0" in rel:
            return None
        p = base / rel
        try:
            if p.is_dir():
                rel, p = posixpath.join(rel, "tsconfig.json"), p / "tsconfig.json"
            text = self.read(p) if self.inside(p) else None
        except (OSError, ValueError):
            return None
        return None if text is None else (rel, text)

    def _ts_info(self, base, project):
        cfg = self._tsconfig(base, "tsconfig.json" if project is None else project)
        if cfg is None:
            return True, False, False, False
        f, blob = cfg
        opaque = False
        if TS_EXTKEY_RE.search(blob):
            m = TS_EXT_RE.search(blob)
            if len(TS_EXTKEY_RE.findall(blob)) == 1 and m and m.group(1).startswith(("./", "../")):
                ext = posixpath.join(posixpath.dirname(f), m.group(1))
                e = self._tsconfig(base, ext if ext.endswith(".json") else ext + ".json")
                if e is None:
                    return True, False, False, False
                opaque = TS_EXTKEY_RE.search(e[1]) is not None
                blob += "\n" + e[1]
            else:
                opaque = True
        return False, "tsbuildinfofile" in blob.lower(), TS_WRITES_RE.search(blob) is not None, opaque

    def classifier(self, scripts, base=None):
        u = self.unsafe()
        base = base if base is not None else self.root
        return Classifier(scripts, ruff_fix="ruff" in u, tool_unk={k: v for k, v in u.items() if k != "ruff"},
                          budget=self.budget, tool_notes=self.tool_notes(),
                          ts_probe=lambda project: self.ts_info(base, project))

    def read_toml(self, p):
        text = self.read(p)
        if text is None:
            return None
        if tomllib is None:
            tables = TOML_HDR_RE.findall(text)
            if not self.no_toml_warned:
                self.no_toml_warned = True
                self.warn("tomllib unavailable (Python < 3.11); TOML tables detected by header regex only")
            data = {}
            for tb in tables:
                d = data
                for part in tb.split("."):
                    if not isinstance(d, dict):
                        break
                    d = d.setdefault(part, {})
            return data
        try:
            return tomllib.loads(text)
        except (tomllib.TOMLDecodeError, RecursionError, ValueError) as e:
            self.warn(f"{self.rel(p)}: TOML parse error ({type(e).__name__}); table detection skipped")
            return None


def probe(s, path, marker_dir=None, markers=()):
    """True if `path` is a regular file that resolves inside the repo root. Warns when it is a plain file
    (not a symlink) in a dir with none of `markers`, i.e. a binary that looks committed to the repo."""
    try:
        if not (path.is_file() and s.inside(path)):
            return False
        mdirs = marker_dir if isinstance(marker_dir, (list, tuple)) else [marker_dir]
        if marker_dir is not None and not path.is_symlink() and not any((d / m).exists() for d in mdirs for m in markers):
            s.warn(f"{s.rel(path)}: committed binary? regular file with no install marker; do not run it")
        return True
    except OSError:
        return False


def which_or_venv(s, name):
    """Returns 'venv', 'global' or None."""
    if not safe_name(name):
        return None
    if probe(s, s.root / ".venv" / "bin" / name, s.root / ".venv", ("pyvenv.cfg",)):
        return "venv"
    if shutil.which(name):
        return "global"
    return None


def node_bin(s, base, name):
    if not safe_name(name) or "/" in name or ":" in name:
        return "no"
    nm = base / "node_modules"
    ok = probe(s, nm / ".bin" / name, [nm, s.root / "node_modules"],  # pnpm workspaces mark the root only
               (".package-lock.json", ".modules.yaml", ".yarn-integrity"))
    return "yes" if ok else "no"


def package_manager(s, base):
    for d in (base, s.root):
        for lock, pm in (("pnpm-lock.yaml", "pnpm"), ("yarn.lock", "yarn"), ("bun.lockb", "bun"), ("bun.lock", "bun")):
            if s.has(d, lock):
                return pm
    return "npm"


def pm_run(pm, name, where):
    n = q(name)
    if not where:
        return f"{pm} run {n}"
    if pm == "npm":
        return f"npm --prefix {q(where)} run {n}"
    if pm == "pnpm":
        return f"pnpm --filter {q('./' + where)} run {n}"
    if pm == "yarn":
        return f"yarn --cwd {q(where)} run {n}"
    return f"bun --cwd {q(where)} run {n}"


def pyright_node_wheel(s):
    """True if the repo venv bundles Node for the pyright wrapper (nodejs_wheel)."""
    lib = s.root / ".venv" / "lib"
    try:
        for py in sorted(lib.glob("python*"))[:5]:
            sp = py / "site-packages"
            if sp.is_dir() and s.inside(sp) and any(True for _ in sp.glob("nodejs_wheel*")):
                return True
    except OSError:
        pass
    return False


def pm_pin(s, pkg):
    """`packageManager` / `devEngines.packageManager` pin in this or the root package.json, else ''."""
    root = s.read_json(s.root / "package.json") if s.has(s.root, "package.json") else None
    for d in (pkg, root):
        if not isinstance(d, dict):
            continue
        v = d.get("packageManager")
        de = d.get("devEngines")
        if isinstance(v, str) and v:
            return v
        if isinstance(de, dict) and de.get("packageManager"):
            return "devEngines.packageManager"
    return ""


def scan_node(s, base, where=""):
    """Node/JS tooling for one directory (root or a workspace)."""
    pkg_path = base / "package.json"
    pkg = s.read_json(pkg_path) if s.has(base, "package.json") else None
    pkg = pkg or {}
    note_ws = f"workspace {where}" if where else ""
    note_ws_arg = f"workspace {where} (path passed as argument; run from repo root)" if where else ""
    tgt = q(where) if where else "."

    def src(p):
        return s.rel(p)

    pm = package_manager(s, base)
    pin = pm_pin(s, pkg)
    if pin.startswith("npm@"):
        pin = ""  # npm is not corepack-shimmed by default; any other pin may be fetched by a nested pnpm/yarn call
    scripts = pkg.get("scripts") if isinstance(pkg.get("scripts"), dict) else {}
    clf = s.classifier(scripts, base)
    covers_tsc = False
    bad_names, rows, over = [], 0, 0
    for name, text in scripts.items():
        if not SCRIPT_RE.fullmatch(name) or not isinstance(text, str):
            continue
        if not safe_name(name):
            bad_names.append(name)
            continue
        if "tsc" in text or name in ("typecheck", "type-check", "tsc"):
            covers_tsc = True
        if rows >= MAX_SCRIPT_ROWS:
            over += 1
            continue
        rows += 1
        parts = text.split()
        first = parts[0] if parts else ""
        installed = node_bin(s, base, first) if re.fullmatch(r"[\w.-]+", first, re.ASCII) and first not in (
            "npm", "pnpm", "yarn", "bun", "node") else "?"
        mode, cnotes = clf.named(name)
        if pin:
            cnotes = [f"packageManager pin {esc(pin[:60])}: corepack/{pm} may download that version "
                      f"(script itself: {mode})"] + cnotes
            mode = worse(mode, UNK)
        notes = "; ".join(filter(None, [note_ws, "runs: " + esc(text[:200]) + ("…" if len(text) > 200 else "")]
                                 + cnotes))
        s.add("node", f"script:{name}", pm_run(pm, name, where), mode, installed, src(pkg_path), notes, pm=base)

    if bad_names:
        s.warn(f"{src(pkg_path)}: {len(bad_names)} scripts skipped (unsafe names), e.g. "
               + ", ".join(repr(n[:40]) for n in bad_names[:3]))
    if over:
        s.warn(f"{src(pkg_path)}: only the first {MAX_SCRIPT_ROWS} lint/format/check scripts listed; {over} more omitted")

    ws_eslint = "; ".join(filter(None, [
        note_ws_arg, "runs with ROOT config on ESLint 9; CI may run from the package - "
                     "prefer the package's own lint script" if where else ""]))
    flat = s.glob(base, "eslint.config.*")
    legacy = s.glob(base, ".eslintrc") + s.glob(base, ".eslintrc.*")
    if "eslintConfig" in pkg:
        legacy.append(pkg_path)
    if flat:
        s.add("node", "eslint", f"npx --no-install eslint {tgt} --max-warnings 0", RO, node_bin(s, base, "eslint"),
              src(flat[0]), ws_eslint, pm=base)
    elif legacy:
        s.add("node", "eslint", f"npx --no-install eslint {tgt} --max-warnings 0", RO, node_bin(s, base, "eslint"),
              src(legacy[0]), "; ".join(filter(None, [ws_eslint, "legacy eslintrc config"])), pm=base)
        s.warn(f"{src(legacy[0])}: legacy eslintrc; migrate with npx @eslint/migrate-config")

    pret = s.glob(base, ".prettierrc*") + s.glob(base, "prettier.config.*")
    if "prettier" in pkg:
        pret.append(pkg_path)
    if pret:
        s.add("node", "prettier", f"npx --no-install prettier --check {tgt}", RO, node_bin(s, base, "prettier"),
              src(pret[0]), note_ws_arg, pm=base)

    biome = s.glob(base, "biome.json") + s.glob(base, "biome.jsonc")
    if biome:
        s.add("node", "biome", f"npx --no-install biome check {tgt}", RO, node_bin(s, base, "biome"),
              src(biome[0]), note_ws_arg, pm=base)

    if s.has(base, "tsconfig.json"):
        note = "a package.json script already runs tsc" if covers_tsc else ""
        tstext = s.read(base / "tsconfig.json") or ""
        if "tsc" in s.unsafe():
            note = "; ".join(filter(None, [note, "tsBuildInfoFile set; scripts running tsc are UNKNOWN"]))

        def ts_add(name, cmd, project):
            bad, tbi, writes, opaque = s.ts_info(base, project)
            mode = UNK if bad or tbi else RO
            s.add("node", name, cmd, mode, node_bin(s, base, "tsc"), src(base / "tsconfig.json"),
                  "; ".join(filter(None, [note_ws_arg, note, "writes *.tsbuildinfo" if writes else "",
                                          TS_OPAQUE if opaque else "",
                                          "tsconfig not analyzable or sets tsBuildInfoFile" if mode == UNK else ""])),
                  pm=base)

        refs = []
        if TS_SOLUTION_RE.search(tstext) and '"references"' in tstext:
            note = "; ".join(filter(None, [note, "solution-style tsconfig: --noEmit checks nothing; "
                                                 "per-project: tsc --noEmit -p <ref>"]))
            for m in itertools.islice(TS_REF_RE.finditer(tstext[tstext.index('"references"'):]), 100):
                rn = posixpath.normpath(m.group(1))
                full = posixpath.normpath(posixpath.join(where, rn)) if where else rn
                try:
                    ok = (safe_path(full) and not full.startswith("/") and (base / rn).exists()
                          and s.inside(base / rn))
                except (OSError, ValueError):
                    ok = False
                if ok and full not in [f for f, _ in refs]:
                    refs.append((full, rn))
                if len(refs) >= 10:
                    break
        for full, rn in refs:
            ts_add("tsc:" + full, f"npx --no-install tsc --noEmit -p {q(full)}", rn)
        if not refs:
            ts_add("tsc", "npx --no-install tsc --noEmit" + (f" -p {tgt}" if where else ""), None)

    ui5 = [p for p in [base / "ui5.yaml"] if s.has(base, "ui5.yaml")] + s.glob(base, "ui5lint.config.*")
    if ui5:
        cmd = "npx --no-install ui5lint" + (f" {q(where + '/**')}" if where else "")
        s.add("node", "ui5lint", cmd, RO, node_bin(s, base, "ui5lint"), src(ui5[0]), note_ws_arg, pm=base)

    staged = s.glob(base, ".lintstagedrc*")
    if "lint-staged" in pkg:
        staged.append(pkg_path)
    if staged:
        cmd = "npx --no-install lint-staged" + (f" --cwd {tgt}" if where else "")
        s.add("node", "lint-staged", cmd, MUT, node_bin(s, base, "lint-staged"), src(staged[0]),
              "; ".join(filter(None, [note_ws, "runs on staged files; may rewrite them"])))


def uv_pins(s):
    """Package names pinned in uv.lock (empty set if none / unreadable)."""
    if not s.has(s.root, "uv.lock"):
        return None
    text = s.read(s.root / "uv.lock") or ""
    return {m.lower() for m in re.findall(r'^name[ \t]*=[ \t]*"([^"]+)"', text, re.M)}


def scan_python(s):
    root = s.root
    pins = uv_pins(s)
    uv = pins is not None
    px = "uv run --frozen --no-sync --offline " if uv else ""
    pyproject = root / "pyproject.toml"
    tool = {}
    if s.has(root, "pyproject.toml"):
        data = s.read_toml(pyproject)
        if data and isinstance(data.get("tool"), dict):
            tool = data["tool"]
    setup_cfg = s.read(root / "setup.cfg") or ""

    def cfg_has(section):
        return re.search(rf"^\[{section}[\]:]", setup_cfg, re.M) is not None

    def installed(name):
        kind = which_or_venv(s, name)
        if kind == "venv":
            return "yes", ""
        if kind == "global":
            if pins and name in pins:
                return "?", "global binary; project pins via uv.lock — use uv run"
            return "yes", ""
        return "no", ""

    ruff_src = None
    ruff_tbl = None
    for name in ("ruff.toml", ".ruff.toml"):
        if s.has(root, name):
            ruff_src = name
            ruff_tbl = s.read_toml(root / name) or {}
            break
    if ruff_src is None and "ruff" in tool:
        ruff_src = "pyproject.toml"
        ruff_tbl = tool["ruff"] if isinstance(tool["ruff"], dict) else {}
    if ruff_src is not None:
        inst, inote = installed("ruff")
        s.add("python", "ruff check", f"{px}ruff check --no-fix .", RO, inst, ruff_src, inote)
        note = "" if "format" in (ruff_tbl or {}) else "(no [tool.ruff.format] section; ruff format uses defaults)"
        s.add("python", "ruff format", f"{px}ruff format --check .", RO, inst, ruff_src, "; ".join(filter(None, [note, inote])))

    def other(name, key, cfg_names, command, extra=None):
        src = None
        if key in tool:
            src = "pyproject.toml"
        elif any(cfg_has(c) for c in cfg_names):
            src = "setup.cfg"
        elif extra and s.has(root, extra):
            src = extra
        if src:
            note = "ruff can replace" if ruff_src is None and name in ("black", "isort", "flake8", "pylint") else ""
            inst, inote = installed(name)
            bad = s.unsafe().get(name)
            s.add("python", name, f"{px}{command}", UNK if bad else RO, inst, src,
                  "; ".join(filter(None, [note, inote, bad])))

    other("black", "black", ["tool:black"], "black --check .")
    other("isort", "isort", ["isort", "tool:isort"], "isort --check-only .")
    other("flake8", "flake8", ["flake8"], "flake8", ".flake8")
    other("pylint", "pylint", ["pylint", "tool:pylint"], "pylint .", ".pylintrc")
    other("mypy", "mypy", ["mypy"], "mypy .", "mypy.ini")
    other("pyright", "pyright", [], "pyright", "pyrightconfig.json")
    if not shutil.which("node") and not pyright_node_wheel(s):
        for row in s.checks:
            if row["ecosystem"] == "python" and row["name"] == "pyright" and row["mode"] == RO:
                row["mode"] = UNK
                row["notes"] = "; ".join(filter(None, [row["notes"],
                                                       "PyPI pyright wrapper may download Node.js (no node on PATH)"]))

    if s.has(root, ".pre-commit-config.yaml"):
        text = s.read(root / ".pre-commit-config.yaml") or ""
        ids = re.findall(r"^[ \t]*-[ \t]*id:[ \t]*(\S+)", text, re.M)
        s.add("hooks", "pre-commit", "pre-commit run --all-files", MUT, "yes" if which_or_venv(s, "pre-commit") else "no",
              ".pre-commit-config.yaml", "hooks may fix files; ids: " + (", ".join(ids) if ids else "none found"))
    if s.has(root, ".husky/pre-commit"):
        s.add("hooks", "husky", ".husky/pre-commit", MUT, "?", ".husky/pre-commit", "git hook; may rewrite files (often runs lint-staged)")


def scan_tasks(s):
    root = s.root
    files = set()  # (st_dev, st_ino): Makefile/makefile on a case-insensitive filesystem is one file
    for fname, runner in (("Makefile", "make"), ("makefile", "make"), ("GNUmakefile", "make"), ("justfile", "just"), ("Justfile", "just")):
        if not s.has(root, fname):
            continue
        try:
            st = (root / fname).stat()
        except OSError:
            continue
        if (st.st_dev, st.st_ino) in files:
            continue
        files.add((st.st_dev, st.st_ino))
        text = s.read(root / fname) or ""
        seen = []
        for m in TARGET_RE.finditer(text):
            t = m.group(1)
            if t not in seen:
                seen.append(t)
                s.add("tasks", f"{runner}:{t}", f"{runner} {t}", UNK, "yes" if shutil.which(runner) else "no", fname, "mode unknown; read the recipe")


def scan_other(s):
    root = s.root
    if s.has(root, "Cargo.toml"):
        inst = "yes" if shutil.which("cargo") else "no"
        s.add("rust", "clippy", "cargo clippy --locked --all-targets -- -D warnings", UNK, inst, "Cargo.toml",
              "may download crates/toolchain; RO only with --offline on a vendored/fetched tree")
        s.add("rust", "rustfmt", "cargo fmt --check", UNK, inst, "Cargo.toml",
              "rustup may download the toolchain named in rust-toolchain.toml")
    if s.has(root, "go.mod"):
        s.add("go", "go vet", "go vet ./...", UNK, "yes" if shutil.which("go") else "no", "go.mod",
              "may download modules/toolchain; GOPROXY=off GOTOOLCHAIN=local prevents it")
    gl = s.glob(root, ".golangci.y*ml")
    if gl:
        gtext = s.read(gl[0]) or ""
        gfix = re.search(r"^[ \t]*fix[ \t]*:[ \t]*true\b", gtext, re.M) is not None
        s.add("go", "golangci-lint", "golangci-lint run", MUT if gfix else UNK,
              "yes" if shutil.which("golangci-lint") else "no", s.rel(gl[0]),
              "config sets fix: true" if gfix else "may download modules")
    if s.has(root, "Gemfile") and s.has(root, ".rubocop.yml"):
        bcfg = s.has(root / ".bundle", "config")
        lock = s.has(root, "Gemfile.lock")
        rtext = s.read(root / ".rubocop.yml") or ""
        remote = re.search(r"^[ \t]*inherit_from[ \t]*:.*https?://|^[ \t]*-[ \t]*['\"]?https?://", rtext, re.M)
        why = (".bundle/config present (may enable auto-install)" if bcfg
               else "no Gemfile.lock: bundle exec would write one" if not lock
               else "remote inherit_from: fetches config; older RuboCop caches it in the repo" if remote else "")
        # BUNDLE_FROZEN makes bundler error instead of rewriting a stale lock (env is overridden by .bundle/config,
        # which is why that case is UNKNOWN)
        s.add("ruby", "rubocop", "BUNDLE_FROZEN=true bundle exec rubocop", UNK if why else RO,
              "yes" if shutil.which("rubocop") else "?", ".rubocop.yml", why)
    sl, sfix, scache, scode = s.style_cfg(root)
    if sl:
        s.add("css", "stylelint", "npx --no-install stylelint '**/*.css'", MUT if sfix else UNK if scode else RO,
              node_bin(s, root, "stylelint"), s.rel(sl[0]),
              "; ".join(filter(None, ["config sets fix (rewrites files)" if sfix else "",
                                      "config is code or not analyzable" if scode else "",
                                      "config cache: true writes .stylelintcache" if scache else ""])), pm=root)
    sh = [p for p in s.glob(root, "*.sh") if SAFE_NAME_RE.fullmatch(p.name)]
    if sh:
        files = " ".join(q("./" + p.name) for p in sh[:MAX_SH])
        s.add("shell", "shellcheck", "shellcheck " + files, RO, "yes" if shutil.which("shellcheck") else "no",
              s.rel(sh[0]), f"first {MAX_SH} of {len(sh)} root *.sh files" if len(sh) > MAX_SH else "")
    md = s.glob(root, ".markdownlint*")
    if md:
        nm = root / "node_modules"
        has_nm = nm.is_dir() and s.inside(nm)
        mfix, mfmt, mcode = s.md_cfg(root)
        mnotes = ["config sets fix: true"] if mfix else []
        mnotes += ["config sets outputFormatters (may write files)"] if mfmt else []
        mnotes += ["config is code (.cjs/.mjs)"] if mcode else []
        nested = s.nested_md2()
        mnotes += [nested] if nested else []
        s.add("markdown", "markdownlint", "npx --no-install markdownlint-cli2 '**/*.md'",
              MUT if mfix else UNK if (mfmt or mcode or nested) else RO,
              node_bin(s, root, "markdownlint-cli2") if has_nm else "?", s.rel(md[0]), "; ".join(mnotes), pm=root)


def scan_ci(s):
    rows = 0
    for p in s.glob(s.root / ".github" / "workflows", "*.y*ml"):
        if rows >= MAX_CI_ROWS:
            s.warn(f"only the first {MAX_CI_ROWS} CI workflow files with lint tooling listed")
            break
        text = s.read(p)
        if text is None:
            continue
        hits = sorted({m.group(0).lower() for m in CI_RE.finditer(text)})
        if hits:
            rows += 1
            s.add("ci", p.name, "(read the workflow for the exact invocation)", UNK, "?", s.rel(p),
                  "; ".join(filter(None, ["unsafe filename" if not safe_name(p.name) else "",
                                          "mentions: " + ", ".join(hits)])))


def natural_key(name):
    return [int(x) if x.isdigit() else x.lower() for x in re.split(r"(\d+)", name)]


def workspace_dirs(s):
    out = []
    for parent in ("packages", "apps"):
        d = s.root / parent
        try:
            if not d.is_dir() or not s.inside(d):
                continue
            subs = sorted((p for p in d.iterdir() if p.is_dir() and not p.is_symlink()),
                          key=lambda p: natural_key(p.name))
        except OSError:
            continue
        ok, bad = [], []
        for sub in subs:
            (ok if safe_path(s.rel(sub)) else bad).append(sub)
        if bad:
            s.warn(f"{parent}/: {len(bad)} workspaces skipped (unsafe directory names), e.g. "
                   + ", ".join(repr(b.name[:40]) for b in bad[:3]))
        if len(ok) > MAX_WORKSPACES:
            s.warn(f"{parent}/: {len(ok)} workspaces found; only the first {MAX_WORKSPACES} scanned")
        out.extend(ok[:MAX_WORKSPACES])
    return out


def run(root):
    s = Scan(root)
    s.dirs = [root] + workspace_dirs(s)
    if s.glob(root, ".env*"):
        s.warn(".env* file at root: bun / yarn berry may load it into package-manager runs")
    for d in s.dirs:
        scan_node(s, d, where=s.rel(d) if d != root else "")
    if s.budget.exhausted:
        s.warn("script analysis work budget exceeded; remaining scripts reported UNKNOWN")
    scan_python(s)
    scan_tasks(s)
    scan_other(s)
    scan_ci(s)
    if s._wover:
        s.warnings.append(f"+{s._wover} more warnings")
    report = {"root": str(root), "checks": s.checks, "warnings": s.warnings}
    if any(c["mode"] == RO for c in s.checks):
        report["notice"] = NOTICE
    return report


def render(report):
    out = [report["notice"], ""] if report.get("notice") else []
    cols = ("check", "command", "mode", "installed", "source")
    by_eco = {}
    for c in report["checks"]:
        by_eco.setdefault(c["ecosystem"], []).append(c)
    for eco, items in by_eco.items():
        rows = [tuple(esc(c[k]) for k in ("name", "command", "mode", "installed", "source")) for c in items]
        widths = [max(len(cols[i]), *(len(r[i]) for r in rows)) for i in range(5)]
        out.append(f"[{esc(eco)}]")
        out.append("  " + "  ".join(cols[i].ljust(widths[i]) for i in range(5)).rstrip())
        for r, c in zip(rows, items):
            out.append("  " + "  ".join(r[i].ljust(widths[i]) for i in range(5)).rstrip())
            if c["notes"]:
                out.append(f"    note: {esc(c['notes'])}")
        out.append("")
    out.append("Warnings:")
    out.extend(f"  - {esc(w)}" for w in report["warnings"]) if report["warnings"] else out.append("  (none)")
    out.append(f"{len(report['checks'])} check(s), {len(report['warnings'])} warning(s)")
    return "\n".join(out)


def main(argv):
    ap = argparse.ArgumentParser(description="Inventory lint/format/type-check tooling without executing anything.")
    ap.add_argument("root", help="repo root directory")
    ap.add_argument("--json", action="store_true", help="emit JSON")
    args = ap.parse_args(argv)
    root = Path(args.root)
    if not root.is_dir():
        sys.stderr.write(f"error: not a directory: {esc(args.root)}\n")
        return 2
    try:
        report = run(root)
        text = json.dumps(report, indent=2) if args.json else render(report)
    except Exception as e:  # noqa: BLE001 - reserved exit 1 for internal errors
        sys.stderr.write(f"internal error: {type(e).__name__}: {esc(e)}\n")
        return 1
    try:
        sys.stdout.buffer.write((text + "\n").encode("utf-8", errors="backslashreplace"))
        sys.stdout.buffer.flush()
    except (OSError, ValueError):
        pass
    return 0 if report["checks"] else 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
