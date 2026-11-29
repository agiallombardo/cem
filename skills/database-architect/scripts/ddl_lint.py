#!/usr/bin/env python3
"""Static lint for PostgreSQL DDL / migration files.

Usage: python3 -I ddl_lint.py [--strict] [--no-implicit-txn] [--] schema.sql [more.sql ...]
       python3 -I ddl_lint.py [options] -        (a path of `-` reads SQL from stdin, reported as <stdin>)
       python3 -I ddl_lint.py -h | --help

Output: one line per finding, `path:LINE: LEVEL [table] message`, where LINE is the first line of the
statement the finding comes from (a merged repeat reads `(×N, lines 11,12,13)`), then a per-file
summary, then (with more than one file) a `total:` line. Findings go to stdout; `cannot read` errors
go to stderr.

Levels: ERROR is for failures that are certain whatever the data or server version (CONCURRENTLY inside
an explicit transaction, a UNIQUE/PRIMARY KEY missing the partition key, CREATE INDEX CONCURRENTLY on a
partitioned table, unterminated literals/comments). WARN is for lock/rewrite hazards and for findings
that rest on a guess (money inferred from a column name, NOT NULL without DEFAULT on a table that may be
empty, a primary key that a later file may add, a NOT VALID foreign key that PG18 accepts); WARN can be
silenced with a pragma, and --strict makes it fail the build. INFO never affects the exit code.

Exit codes:
  0  no ERROR findings (and, with --strict, no WARN findings); also -h/--help
  1  at least one ERROR finding (with --strict: ERROR or WARN)
  2  usage error (no files, unknown option), or at least one file could not be read — including a
     file that is not UTF-8 text (UTF-16/32 with a BOM is decoded; NUL bytes or invalid UTF-8 are
     refused, never linted lossily); takes precedence over 1
Input is read as UTF-8 (BOM optional); CRLF and lone CR line ends are treated as LF.

Transactions: a file with no explicit BEGIN / START TRANSACTION / COMMIT / END is assumed to run
inside ONE implicit transaction, because migration tools (Alembic, Rails, Django, Flyway) wrap
each file in one. In that case `SET LOCAL lock_timeout` counts, ADD … NOT VALID followed by
VALIDATE CONSTRAINT of the same constraint WARNs (the ADD's lock is held through the scan), and
CREATE INDEX / DROP INDEX / REINDEX / DETACH PARTITION … CONCURRENTLY are WARN (disable the tool's
transaction for that file) instead of ERROR. A file with explicit transaction control keeps ERROR.
  --no-implicit-txn   assume a file with no explicit BEGIN is NOT in a transaction (for files run
                      by plain `psql -f`, where each statement autocommits and SET LOCAL is a no-op)

Suppression: a comment line `-- ddl-lint: ignore <reason>` on its own line, immediately
before a statement's first line (no blank line between), suppresses that one statement's
WARN and INFO findings, including its end-of-file findings (missing index, RLS, NOT VALID
never validated). ERRORs are never suppressible: they are still reported, and the summary
says "(not suppressible)". The reason is required. A pragma that is reasonless, uses the
bracket form `ignore[...]`, is not adjacent to a statement, trails a statement on the same
line, or precedes nothing (or only BEGIN/COMMIT) is itself a WARN and suppresses nothing.
Suppressed findings are counted in the summary line ("N suppressed").

Heuristic (tokenizer + regex per statement), not a full parser: treat findings
as prompts to fix or justify, not ground truth. Use --strict in CI so lock and
rewrite hazards (WARN) fail the build.
"""
import functools
import re
import sys
import unicodedata

# ---------------------------------------------------------------- tokenizer

_WORD = re.compile(r"[^\s\ufeff'\"$;/\-\\]+")
_WS = re.compile(r"[\s\ufeff]+")
_DOLLAR = re.compile(r"\$(?:[^\W\d]\w{0,62})?\$")
_STD_STR = re.compile(r"(?:[^']|'')*'")
_E_STR = re.compile(r"(?:[^'\\]|\\.|'')*'", re.S)
_COMMENT_EDGE = re.compile(r"/\*|\*/")
_COPY_STDIN = re.compile(r"copy\b.*\bfrom stdin\b", re.I)
_COPY_META = re.compile(r"\\copy\b.*\bfrom\s+(p?)stdin\b", re.I)
_META_G = re.compile(r"\\(?:g|gx|gset|gexec|gdesc)(?=[\s|(]|$)")  # psql meta-commands that send the buffer
_PRAGMA = re.compile(r"--\s*ddl-lint:\s*ignore\b(.*)", re.I | re.S)
_ATOMIC_HEAD = re.compile(r"create\s+(?:or\s+replace\s+)?(?:function|procedure)\b", re.I)
_ATOMIC = re.compile(r"\bbegin\s+atomic\b", re.I)
_DEPTH = re.compile(r"(\bas\s+|\.\s*)?\b(case|end)\b", re.I)  # a label (`AS end`) or `t.end` is not a keyword
_QID = re.compile(r'"(?:[^"]|"")*"')
MAX_NOTES = 20


def tokenize(sql):
    """Split SQL into statements in one linear pass.

    Returns (statements, notes):
      statements - list of (src, masked, pragma, line)
        src    - comments removed, whitespace collapsed, literals kept verbatim
        masked - same, but string and dollar-quoted bodies emptied ('' / $$ $$),
                 so keyword searches never look inside literals or function bodies
        pragma - the reason of a `-- ddl-lint: ignore <reason>` comment line that
                 sits on the line immediately before the statement's first line (or
                 on its own line inside the statement), else None
        line   - 1-based line of the statement's first token
      notes - [(level, message, line)] tokenizer-level problems (unterminated literal or
              comment, malformed pragma)
    Understands '...' ('' escapes), E'...' (backslash escapes), "..." identifiers,
    $tag$...$tag$, -- and nested /* */ comments, psql \\meta lines (\\g* ends a
    statement; \\copy ... from stdin data is skipped), COPY FROM stdin, and
    CREATE FUNCTION/PROCEDURE ... BEGIN ATOMIC ... END bodies (inner ';' do not split).
    """
    out, notes = [], []
    src, msk = [], []
    n, i = len(sql), 0
    pend = [None]  # pragma reason attached to the statement being built
    pl = [None, None]  # own-line pragma waiting for the next statement: [its line, its reason]
    at = [None, 0]  # BEGIN ATOMIC: [open depth or None, index into msk already scanned]
    st_line = [1]  # line of the first token of the statement being built
    lc = [0, 1]  # incremental line counter: [position, line number at position]
    extra = [0]

    def line_of(pos):
        lc[1] += sql.count("\n", lc[0], pos)
        lc[0] = pos
        return lc[1]

    def note(level, msg, ln=None):
        if len(notes) < MAX_NOTES:
            notes.append((level, msg, ln))
        else:
            extra[0] += 1

    def start(pos):
        """A token is about to enter the statement buffer; if it opens a statement, settle a waiting pragma."""
        if src:
            return
        st_line[0] = ln = line_of(pos)
        if pl[0] is not None:
            if ln == pl[0] + 1:
                pend[0] = pl[1]
            else:
                note("WARN", "pragma not adjacent to a statement; suppresses nothing — put `-- ddl-lint: ignore <reason>` on the line immediately before it", pl[0])
            pl[0] = None

    def space():
        if src and src[-1] != " ":
            src.append(" ")
            msk.append(" ")

    def emit():
        s, m = "".join(src).strip(), "".join(msk).strip()
        src.clear()
        msk.clear()
        at[0] = None
        if m:
            out.append((s, m, pend[0], st_line[0]))
            pend[0] = None
        return m

    def depth_delta(text):
        d = 0
        for w in _DEPTH.finditer(text):
            if w.group(1):  # `AS end` / `t.end`: a name, not a keyword
                continue
            d += 1 if w.group(2).lower() == "case" else -1
        return d

    def in_atomic_body():
        """True when the ';' just reached is inside CREATE FUNCTION ... BEGIN ATOMIC ... END."""
        if at[0] is None:
            text = "".join(msk)
            if not _ATOMIC_HEAD.match(text):
                return False
            text = _QID.sub('""', text)  # "end" / "case" / "begin atomic" as quoted names are not keywords
            am = _ATOMIC.search(text)
            if not am:
                return False
            at[0] = 1 + depth_delta(text[am.end():])
        else:
            at[0] += depth_delta(_QID.sub('""', "".join(msk[at[1]:])))
        at[1] = len(msk)
        if at[0] > 0:
            return True
        at[0] = None
        return False

    while i < n:
        c = sql[i]
        if c.isspace() or c == "\ufeff":
            i = _WS.match(sql, i).end()
            space()
        elif c == "-" and sql.startswith("--", i):
            j = sql.find("\n", i)
            j = n if j < 0 else j
            pm = _PRAGMA.match(sql, i, j)
            if pm:
                own = not sql[sql.rfind("\n", 0, i) + 1 : i].replace("\ufeff", "").strip()
                raw_reason = pm.group(1)
                reason = raw_reason.strip()
                if not own:
                    note("WARN", "pragma must be on its own line before the statement; a trailing `-- ddl-lint: ignore` suppresses nothing", line_of(i))
                elif raw_reason.startswith("["):
                    note("WARN", "scoped pragma not supported; use `-- ddl-lint: ignore <reason>` (suppresses nothing)", line_of(i))
                elif not reason:
                    note("WARN", "`-- ddl-lint: ignore` has no reason, so it suppresses nothing — write `-- ddl-lint: ignore <reason>`", line_of(i))
                elif src:  # inside a multi-line statement: applies to that statement
                    pend[0] = reason
                else:
                    if pl[0] is not None:
                        note("WARN", "pragma not adjacent to a statement; suppresses nothing — put `-- ddl-lint: ignore <reason>` on the line immediately before it", pl[0])
                    pl[0], pl[1] = line_of(i), reason
            i = j
            space()
        elif c == "/" and sql.startswith("/*", i):
            depth, j, cstart = 0, i, i
            while True:
                m = _COMMENT_EDGE.search(sql, j)
                if not m:
                    if depth > 0:
                        note("ERROR", f"unterminated block comment starting line {line_of(cstart)}; rest not checked", line_of(cstart))
                    j = n
                    break
                depth += 1 if m.group() == "/*" else -1
                j = m.end()
                if depth == 0:
                    break
            i = j
            space()
        elif c == "'":
            prev = sql[i - 1] if i else ""
            start(i)
            e_str = bool(prev) and prev in "eE" and (i < 2 or not (sql[i - 2].isalnum() or sql[i - 2] in "_$"))
            m = (_E_STR if e_str else _STD_STR).match(sql, i + 1)
            if not m:
                note("ERROR", f"unterminated string literal starting line {line_of(i)}; rest not checked", line_of(i))
            j = m.end() if m else n
            src.append(sql[i:j])
            msk.append("''")
            i = j
        elif c == '"':
            start(i)
            j = i + 1
            while True:
                k = sql.find('"', j)
                if k < 0:
                    note("ERROR", f"unterminated quoted identifier starting line {line_of(i)}; rest not checked", line_of(i))
                    j = n
                    break
                if sql.startswith('""', k):
                    j = k + 2
                    continue
                j = k + 1
                break
            src.append(sql[i:j])
            msk.append(sql[i:j])
            i = j
        elif c == "$":
            m = _DOLLAR.match(sql, i)
            prev = sql[i - 1] if i else ""
            start(i)
            if m and not (prev and (prev.isalnum() or prev in "_$")):
                tag = m.group()
                k = sql.find(tag, m.end())
                if k < 0:
                    note("ERROR", f"unterminated dollar-quoted string ({tag}) starting line {line_of(i)}; rest not checked", line_of(i))
                j = n if k < 0 else k + len(tag)
                src.append(sql[i:j])
                msk.append("$$ $$")
                i = j
            else:
                src.append(c)
                msk.append(c)
                i += 1
        elif c == ";":
            if in_atomic_body():
                src.append(";")
                msk.append(";")
                i += 1
                continue
            m = emit()
            i += 1
            if _COPY_STDIN.match(m):  # psql COPY data follows until a line "\."
                k = sql.find("\n\\.", i)
                if k < 0:
                    note("INFO", f"COPY data runs to EOF starting line {line_of(i) + 1}; rest not checked", line_of(i) + 1)
                i = n if k < 0 else k + 3
        elif c == "\\":  # psql meta-command: runs to end of line
            j = sql.find("\n", i)
            j = n if j < 0 else j
            if msk and _META_G.match(sql, i, j):  # \g, \gx, \gset, \gexec, \gdesc send the buffer
                emit()
            cm = _COPY_META.match(sql, i, j)
            if cm and not cm.group(1):  # \copy ... from stdin: inline data until "\."
                k = sql.find("\n\\.", j)
                if k < 0:
                    note("INFO", f"COPY data runs to EOF starting line {line_of(i) + 1}; rest not checked", line_of(i) + 1)
                i = n if k < 0 else k + 3
            else:
                if cm:  # pstdin reads psql's own stdin: the lines that follow are ordinary script lines
                    note("INFO", "`\\copy … FROM pstdin` reads psql's own stdin, not the lines that follow; they are linted as statements", line_of(i))
                i = j
        else:
            m = _WORD.match(sql, i)
            j = m.end() if m else i + 1
            start(i)
            src.append(sql[i:j])
            msk.append(sql[i:j])
            i = j
    if in_atomic_body():
        note("ERROR", f"unterminated BEGIN ATOMIC body starting line {st_line[0]}; rest not checked", st_line[0])
    emit()
    if pl[0] is not None:
        notes.append(("WARN", "`-- ddl-lint: ignore` is not followed by a statement, so it suppresses nothing", pl[0]))
    if extra[0]:
        notes.append(("WARN", f"{extra[0]} more tokenizer problem(s) not shown", None))
    return out, notes


# ---------------------------------------------------------------- helpers

IDENT = r'(?:"(?:[^"]|""){1,1024}"|[^\W\d][\w$]{0,1023})'
QNAME = rf"{IDENT}(?:\s?\.\s?{IDENT}){{0,2}}"
_IDENT_RE = re.compile(IDENT)


def _trunc(part):
    """Postgres truncates identifiers to 63 bytes."""
    b = part.encode("utf-8")
    return part if len(b) <= 63 else b[:63].decode("utf-8", "ignore")


def norm(name):
    """Normalize an identifier / qualified name: unquote quoted parts, lowercase the rest, drop `public.`."""
    parts = [p.group() for p in _IDENT_RE.finditer(name)]
    parts = [_trunc(p[1:-1].replace('""', '"') if p.startswith('"') else p.lower()) for p in parts]
    if len(parts) == 2 and parts[0] == "public":
        parts = parts[1:]
    return ".".join(parts)


def san(text, limit=80):
    """Make user-derived text safe to echo: printable only, single-spaced, truncated."""
    text = "".join(ch if unicodedata.category(ch)[0] != "C" else " " for ch in str(text))
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def paren_span(s, start):
    """Given s[start] == '(', return the index just past the matching ')'."""
    depth = 0
    for i in range(start, len(s)):
        if s[i] == "(":
            depth += 1
        elif s[i] == ")":
            depth -= 1
            if depth == 0:
                return i + 1
    return len(s)


def split_top(body):
    parts, depth, start = [], 0, 0
    for i, ch in enumerate(body):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif ch == "," and depth == 0:
            parts.append(body[start:i].strip())
            start = i + 1
    tail = body[start:].strip()
    if tail or parts:
        parts.append(tail)
    return parts


def blank_parens(s):
    """Replace the contents of every parenthesized span with spaces (positions preserved)."""
    out, depth = [], 0
    for ch in s:
        if ch == ")":
            depth -= 1
        out.append(ch if depth <= 0 or ch in "()" else " ")
        if ch == "(":
            depth += 1
    return "".join(out)


def col_list(inner):
    """Column names from a '(a, "B", lower(c))' list body; expressions are kept as-is (lowercased)."""
    cols = []
    for part in split_top(inner):
        if not part:
            continue
        m = re.match(rf"({IDENT})(?:\s|$)", part)
        cols.append(norm(m.group(1)) if m and "(" not in part else part.lower())
    return cols


def table_list(rest):
    """Table names of 'a, ONLY b, c [CASCADE|RESTART IDENTITY ...]'."""
    rest = re.split(r"\s(?:restart|continue|cascade|restrict|in|nowait)\b", " " + rest, maxsplit=1)[0]
    names = []
    for part in split_top(rest):
        pm = re.match(rf"\s*(?:only\s+)?({QNAME})", part, re.I)
        if pm:
            names.append(norm(pm.group(1)))
    return names


def find_dml(low):
    """(kind, offset) of the UPDATE/DELETE that a statement runs, or None. Handles WITH ... UPDATE."""
    m = re.match(r"(update|delete)\b", low)
    if m:
        return m.group(1), 0
    if re.match(r"with\b", low):
        m = re.search(r"(?<!for )(?<!key )(?<!do )\b(update|delete from)\b", blank_parens(low))
        if m:
            return m.group(1).split()[0], m.start()
    return None


def paren_after(s, pos):
    """Body of the first (...) at/after pos, or None."""
    k = s.find("(", pos)
    if k < 0:
        return None
    return s[k + 1 : paren_span(s, k) - 1]


# Strong money words count anywhere in a name; weak ones only as the last word, as the bare
# name, or directly before a strong word / currency unit. A trailing quantity/unit word wins;
# a trailing currency unit (value_usd, hourly_rate_usd) means money even after such a word.
STRONG_MONEY = {"amount", "amounts", "amt", "price", "prices", "cost", "costs", "fee", "fees", "balance",
                "balances", "cents", "subtotal", "salary", "revenue", "wage", "wages", "vat", "commission",
                "tip", "refund", "payout", "deposit", "budget", "spend", "margin", "surcharge", "penalty",
                "bonus", "income", "expense", "expenses", "cash", "mrr", "arr", "ltv"}
WEAK_MONEY = {"total", "tax", "paid", "discount"}
MONEY_UNITS = {"minor", "usd", "eur", "gbp", "jpy", "cad", "aud", "chf", "cents"}
NOT_MONEY_LAST = {"rate", "pct", "percent", "ratio", "kg", "g", "km", "m", "s", "ms", "sec", "secs", "seconds",
                  "minutes", "hours", "days", "pages", "items", "votes", "count", "qty", "quantity", "score",
                  "id", "weight", "distance", "duration", "elasticity", "coefficient", "factor", "multiplier",
                  "growth", "index", "rank", "tier", "center", "centre", "ml", "l", "sensitivity", "function"}
NOT_MONEY_NAMES = {"query_cost"}  # planner cost units, not currency


def is_money(raw):
    """True if the (raw, case-preserved) column name looks like a money amount."""
    if raw.startswith('"') and raw.endswith('"') and len(raw) >= 2:
        raw = raw[1:-1].replace('""', '"')
    raw = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", raw)  # camelCase before lowercasing
    raw = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", raw)
    toks = [t for t in re.split(r"[^a-z0-9]+", raw.lower()) if t]
    if not toks or "_".join(toks) in NOT_MONEY_NAMES:
        return False
    if toks[-1] in MONEY_UNITS and len(toks) > 1:
        return True
    if toks[-1] in NOT_MONEY_LAST:
        return False
    for i, tok in enumerate(toks):
        if tok in STRONG_MONEY:
            return True
        nxt = toks[i + 1] if i + 1 < len(toks) else None
        if tok == "credit" and nxt == "limit":
            return True
        if tok in WEAK_MONEY and (nxt is None or nxt in STRONG_MONEY or nxt in MONEY_UNITS):
            return True
    return False


def snake(name):
    """camelCase / PascalCase -> snake_case (Prisma-style "createdAt" -> created_at)."""
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    name = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    return name.lower()


_TYPE_END = re.compile(
    r"\s(?:not|null|default|primary|references|check|unique|generated|collate|constraint)\b", re.I)


@functools.lru_cache(maxsize=4096)
def canon_type(raw):
    """(base, full) canonical type: 'timestamp with time zone' -> ('timestamptz', ...)."""
    t = " ".join(raw.lower().split())
    t = re.sub(r"\s*\(\s*", "(", t)
    t = re.sub(r"\s*\)", ")", t)
    t = re.sub(r"\s*,\s*", ",", t)
    t = re.sub(r"^pg_catalog\.", "", t)
    t = t.replace('"', "")
    m = re.match(r"timestamp(?![a-z_0-9])(\(\d+\))?(?: (with|without) time zone)?", t)
    if m:
        full = ("timestamptz" if m.group(2) == "with" else "timestamp") + (m.group(1) or "")
        return full.split("(")[0], full + t[m.end():]
    for a, b in (("character varying", "varchar"), ("character", "char"), ("double precision", "float8"),
                 ("timestamptz", "timestamptz"), ("integer", "int"), ("int4", "int"), ("int8", "bigint"),
                 ("int2", "smallint"), ("decimal", "numeric"), ("float4", "real")):
        if t == a or t.startswith(a + "(") or t.startswith(a + "[") or t.startswith(a + " "):
            t = b + t[len(a):]
            break
    base = re.match(r"[a-z_0-9]*", t).group()
    if base == "float":
        base = "float8"
    return base, t


def parse_column(item):
    """'name type constraints...' -> (name, base, fulltype, rest, raw_name) or None."""
    m = re.match(rf"({IDENT})\s+", item)
    if not m:
        return None
    after = item[m.end():]
    e = _TYPE_END.search(" " + after)
    typ = after[: e.start()] if e else after
    rest = after[len(typ):]
    if not typ.strip():
        return None
    base, full = canon_type(typ)
    rest = re.sub(r"\bon (?:delete|update) set default\b", " ", rest.lower())
    return norm(m.group(1)), base, full, rest, m.group(1)


SERIALS = ("serial", "bigserial", "smallserial", "serial2", "serial4", "serial8")


def _after(word_re, text, then_re):
    """True if then_re occurs after the first match of word_re (linear, no backtracking)."""
    m = re.search(word_re, text)
    return bool(m and re.search(then_re, text[m.end():]))


def is_identity(rest):
    return _after(r"\bgenerated\b", rest, r"\bidentity\b")


def is_stored_generated(rest):
    return _after(r"\bgenerated always as\b", rest, r"\bstored\b")


def has_not_null(rest):
    return bool(re.search(r"(?<!\bis )\bnot null\b", blank_parens(rest)))


STABLE_DEFAULTS = (r"\b(now\(\s*\)|current_timestamp\b|current_date\b|localtimestamp\b|"
                   r"transaction_timestamp\(\s*\)|statement_timestamp\(\s*\))")
_DEFAULT_END = re.compile(r"(?<!\bis )\b(not\s+null|null|references|check|constraint|unique|primary\s+key|generated|collate)\b")
VOLATILE_DEFAULTS = (r"\b(clock_timestamp|timeofday|gen_random_uuid|uuid_generate_v\w+|uuidv\w+|random|nextval)"
                     r"\s*\(")
_CALL = re.compile(r"(?<![\w$.])([a-z_][\w$]*(?:\.[a-z_][\w$]*)?)\s*\(")  # left-anchored: linear on long words
SAFE_CALLS = {"now", "current_timestamp", "current_date", "current_time", "localtimestamp", "localtime",
              "transaction_timestamp", "statement_timestamp", "cast", "coalesce", "nullif", "greatest", "least",
              "array", "row", "varying", "and", "or", "not", "in", "is", "as", "case", "when", "then", "else",
              "end", "any", "all", "exists", "between", "like", "interval"}


def has_unknown_call(dflt):
    """True if a DEFAULT expression calls a function we cannot prove stable (type casts excluded)."""
    for m in _CALL.finditer(dflt):
        if m.group(1).split(".")[-1] in SAFE_CALLS:
            continue
        pre = dflt[max(0, m.start() - 8) : m.start()].rstrip()
        if pre.endswith("::") or pre.endswith(" as"):  # a type name: ::numeric(10,2), CAST(x AS varchar(5))
            continue
        return True
    return False
CON_PREFIX = rf"(?:constraint\s+({IDENT})\s+)?"


# ---------------------------------------------------------------- lint

_LIT = r"(?:\d+(?:\.\d+)?|''|\$\d+|:\w+)"
_KEYCOL = r"(?<![\w.])(?:\w+\.)?(id|uuid|key|slug|\w+_id)"
_POINT = re.compile(
    _KEYCOL + rf"\s*(?:=\s*(?:{_LIT}|\(\s*select\b|any\s*\(\s*(?:\$\d+|:\w+)\s*\))"
    rf"|in\s*\(\s*{_LIT}(?:\s*,\s*{_LIT})*\s*\))")
_CMP = r"(?<![<>=\-])(>=|<=|>|<)(?![>=])"
_COL = r"(?:\w+\.){0,2}\w+"


def _point_update(cond):
    """True if a WHERE clause addresses rows by key (id = 5, id = ANY($1), id IN (1,2), id = :p, id = (SELECT …)).
    tenant_id = <literal> is a tenant-wide update, not a point update; an OR defeats the key."""
    if re.search(r"\bor\b", blank_parens(cond)):
        return False
    return any(m.group(1) != "tenant_id" for m in _POINT.finditer(cond))


def _bounded(low):
    """True if a statement is batched: LIMIT, ctid, BETWEEN, or a lower AND an upper bound on one column."""
    if re.search(r"\b(limit|between|ctid)\b", low):
        return True
    lower, upper = set(), set()
    for m in re.finditer(rf"(?<![\w.])({_COL})\s*{_CMP}", low):  # col > x
        (lower if m.group(2).startswith(">") else upper).add(m.group(1))
    for m in re.finditer(rf"(?<![\w$:.])(?:\d+|''|\$\d+|:\w+)\s*{_CMP}\s*({_COL})", low):  # x < col
        (lower if m.group(1).startswith("<") else upper).add(m.group(2))
    return bool(lower & upper)


def exclude_prefix(text):
    """Leading plain-column `col WITH =` elements of `EXCLUDE [USING m] (…)` (text starts at EXCLUDE).

    The exclusion constraint's index serves lookups on these leading columns, like a btree prefix. An
    element that is an expression (COALESCE(col, 0)) or uses another operator ends the prefix."""
    inner = paren_after(text, 0)
    cols = []
    for part in split_top(inner or ""):
        em = re.match(rf"({IDENT})(?:\s+{QNAME})?\s+with\s*=\s*$", part, re.I)
        if not em:
            break
        cols.append(norm(em.group(1)))
    return cols


_NND = re.compile(r"\bunique\s+nulls\s+not\s+distinct\b|\bnulls\s+not\s+distinct\b", re.I)


def lint(sql, implicit_txn=True):
    """Return ([(level, table, message, count, lines)], suppressed_count, pragma'd_error_count).

    `lines` is the sorted list of distinct 1-based source lines (first line of the statement) the finding
    came from; a merged repeat has count > 1.

    A pragma suppresses WARN and INFO findings of its own statement only; an ERROR under a pragma is
    still reported (and counted in the third value)."""
    findings = {}  # (level, table, msg) -> [occurrences, set of source lines]
    suppressed, nosup = [0], [0]
    cur = [None]  # `-- ddl-lint: ignore` reason of the statement being linted
    cur_ln = [None]  # first source line of the statement being linted
    sups = {}  # (kind, key) -> pragma reason of the statement that originated a finding reported after the loop
    origin_ln = {}  # (kind, key) -> source line of that originating statement

    def rec(key, sup):
        """Remember the originating statement's pragma and line; an unpragma'd origin always wins."""
        if key not in sups or sup is None:
            sups[key] = sup
            origin_ln[key] = cur_ln[0]

    def add(level, table, msg, sup=None, line=None):
        if sup is None:
            sup = cur[0]
        if line is None:
            line = cur_ln[0]
        if sup is not None:
            if level != "ERROR":
                suppressed[0] += 1
                return
            nosup[0] += 1  # ERRORs are never suppressible
        rec_ = findings.setdefault((level, san(table, 64), msg), [0, set()])
        rec_[0] += 1
        if line is not None:
            rec_[1].add(line)

    stmts, notes = tokenize(sql)
    explicit_txn = any(re.match(r"(begin|start transaction|commit|end)\b", m_.lower())
                       and not re.match(r"(begin atomic|commit prepared)\b", m_.lower()) for _s, m_, _p, _l in stmts)
    implicit = implicit_txn and not explicit_txn  # no explicit txn control: the migration tool's transaction wraps the file
    for level, msg, ln in notes:
        add(level, "-", msg, line=ln)
    fk_cols = []  # (table, [cols], sup, line)
    indexed_prefixes = {}  # table -> list of column-lists (PK, UNIQUE, indexes)
    partitioned = {}  # table -> key cols, or None when the key contains an expression
    part_parents = set()  # tables known to be partitioned from PARTITION OF / ATTACH / DETACH (not created here)
    has_pk, pk_cols_by_table, pk_pending = set(), {}, []
    in_txn = implicit
    nnd_tables = set()  # tables with UNIQUE NULLS NOT DISTINCT (stands in for a PK)
    lock_session, lock_local, lock_snap = False, False, False
    created_here = set()  # tables created in this file (new and empty → lock warnings don't apply)
    table_cols = {}  # table created in this file -> its column names
    pending_currency = []  # (table, column, sup, line): money column ADDed to a table created here
    tenant_tables, rls_enabled, rls_forced = set(), set(), set()
    savepoints = {}  # name -> (lock_session, lock_local) at SAVEPOINT time
    not_valid = {}  # (table, constraint) -> originating statement's pragma
    nv_ln = {}  # (table, constraint) -> line of the ADD … NOT VALID statement
    validated = set()  # (table, constraint)
    stmt_nv, txn_nv = set(), set()  # (table, constraint) added NOT VALID in this statement / open transaction
    nn_checks = {}  # (table, col) -> [constraint names] with CHECK (col IS NOT NULL)

    def txn_hazard(t, what):
        """`what` cannot run inside a transaction block: ERROR for an explicit one, WARN for the implicit wrapper."""
        if implicit:
            add("WARN", t, f"{what} inside a transaction block — migration tools wrap files in a transaction — disable that for this file (it fails inside one)")
        else:
            add("ERROR", t, f"{what} inside a transaction block — it will fail")

    def credit_pk(t, cols):
        has_pk.add(t)
        if cols is not None:
            pk_cols_by_table[t] = cols
            indexed_prefixes.setdefault(t, []).append(cols)

    def fmt_key(key):
        return f"({san(', '.join(key))})"

    def check_unique_vs_partition(t, cols):
        if t not in partitioned:
            return
        key = partitioned[t]
        if key is None:
            add("ERROR", t, "UNIQUE is not allowed when the partition key is an expression — Postgres rejects it; partition by a plain column")
        elif not set(key) <= set(cols):
            add("ERROR", t, f"UNIQUE ({san(', '.join(cols))}) must include partition key {fmt_key(key)}")

    def type_checks(t, name, raw, base, full):
        """Per-column type hazards, shared by CREATE TABLE, ADD COLUMN and ALTER COLUMN TYPE."""
        if base in ("real", "float8") and is_money(raw):
            add("WARN", t, f"{san(name)}: floating-point type for money (guessed from the column name — add `-- ddl-lint: ignore <reason>` if it is not money) — use numeric(p,s) or bigint minor units")
        if base == "money":
            add("WARN", t, f"{san(name)}: `money` type is locale-dependent — use numeric + currency column")
        if base == "timestamp":
            add("WARN", t, f"{san(name)}: timestamp without time zone — use timestamptz for instants (OK only for future local times + zone column)")
        if base == "int" and name == "id":
            add("WARN", t, f"{san(name)}: 32-bit id — use bigint")
        if full == "varchar(255)":
            add("INFO", t, f"{san(name)}: varchar(255) cargo-cult — use text (+ CHECK on length if needed)")
        if name.endswith("_at") and base == "date":
            add("INFO", t, f"{san(name)}: *_at named but typed date — name *_on/*_date or use timestamptz")

    def alter_action(t, act):
        """Evaluate one ALTER TABLE action; record state, return hazards for a populated table."""
        al, out = act.lower(), []
        if re.match(r"enable row level security\b", al):
            rls_enabled.add(t)
            rec(("rlsen", t), cur[0])
            return out
        if re.match(r"disable row level security\b", al):
            rls_enabled.discard(t)
            return out
        if re.match(r"force row level security\b", al):
            rls_forced.add(t)
            rec(("force", t), cur[0])
            return out
        if re.match(r"no force row level security\b", al):
            rls_forced.discard(t)
            return out
        vm = re.match(rf"validate constraint ({IDENT})", act, re.I)
        if vm:
            cn = norm(vm.group(1))
            validated.add((t, cn))
            if (t, cn) in stmt_nv or (in_txn and (t, cn) in txn_nv):
                out.append(("WARN", "VALIDATE CONSTRAINT in the same transaction/statement as its ADD … NOT VALID — the ACCESS EXCLUSIVE lock from the ADD is held for the whole scan; commit the ADD first, then VALIDATE in its own transaction"))
            return out
        cm = re.match(rf"add {CON_PREFIX}", act, re.I)
        kind = re.match(r"(check|foreign key|unique|primary key|exclude)\b", act[cm.end():], re.I) if cm else None
        if kind:
            cn = norm(cm.group(1)) if cm.group(1) else None
            k, tail = kind.group(1).lower(), act[cm.end():]
            nv = bool(re.search(r"\bnot valid\b", blank_parens(al)))
            if k in ("check", "foreign key"):
                if nv and cn:
                    nv_ln.setdefault((t, cn), cur_ln[0])
                    not_valid.setdefault((t, cn), cur[0])
                    if cur[0] is None:
                        not_valid[(t, cn)] = None
                        nv_ln[(t, cn)] = cur_ln[0]
                    stmt_nv.add((t, cn))
                    if in_txn:
                        txn_nv.add((t, cn))
                if nv and k == "foreign key" and (t in partitioned or t in part_parents):
                    add("WARN", t, "NOT VALID FK on a partitioned table fails on PG≤17 (PG18+ accepts it; ignore this if you target PG18+) — use the per-partition recipe")
                if not nv:
                    msg = "ADD FOREIGN KEY/CHECK without NOT VALID — full scan under lock (CHECK: ACCESS EXCLUSIVE, blocks reads); add NOT VALID then VALIDATE"
                    if k == "foreign key" and (t in partitioned or t in part_parents):
                        msg += " (NOT VALID is unsupported on a partitioned parent on PG≤17; see the per-partition recipe)"
                    out.append(("WARN", msg))
                if k == "check":
                    nm = re.match(rf"check\s*\(\s*({IDENT})\s+is not null\s*\)", tail, re.I)
                    if nm and cn:
                        nn_checks.setdefault((t, norm(nm.group(1))), []).append(cn)
                else:
                    inner = paren_after(tail, 0)
                    if inner is not None:
                        fk_cols.append((t, col_list(inner), cur[0], cur_ln[0]))
            elif k in ("unique", "primary key"):
                using = re.search(r"\busing index\b", al)
                inner = None if using else paren_after(tail, 0)
                cols = col_list(inner) if inner is not None else None
                if k == "unique" and _NND.match(tail):
                    nnd_tables.add(t)
                if k == "primary key":
                    credit_pk(t, cols)
                elif cols is not None:
                    indexed_prefixes.setdefault(t, []).append(cols)
                if not using:
                    out.append(("WARN", "ADD UNIQUE/PK builds index under lock — CREATE UNIQUE INDEX CONCURRENTLY then ADD CONSTRAINT ... USING INDEX"))
            else:
                ep = exclude_prefix(tail)
                if ep:
                    indexed_prefixes.setdefault(t, []).append(ep)
                out.append(("WARN", "ADD CONSTRAINT … EXCLUDE builds its index under ACCESS EXCLUSIVE (no CONCURRENTLY) — blocks reads and writes for the build"))
            return out
        am = re.match(r"add (?:column )?(?:if not exists )?(?!(?:constraint|primary|unique|foreign|check|exclude)\b)", act, re.I)
        if am:
            col = parse_column(act[am.end():])
            if not col:
                return out
            name, base, full, crest, raw = col
            type_checks(t, name, raw, base, full)
            if t in table_cols:
                table_cols[t].add(name)
                if is_money(raw) and base in ("numeric", "bigint", "int", "smallint"):
                    pending_currency.append((t, name, cur[0], cur_ln[0]))
            if re.search(r"\breferences\b", crest):
                fk_cols.append((t, [name], cur[0], cur_ln[0]))
                out.append(("WARN", "ADD COLUMN … REFERENCES validates the new foreign key with a scan of the table under ACCESS EXCLUSIVE (and SHARE ROW EXCLUSIVE on the referenced table) — add the column, then ADD CONSTRAINT … FOREIGN KEY … NOT VALID + VALIDATE"))
            if re.search(r"\bunique\b", crest):
                indexed_prefixes.setdefault(t, []).append([name])
                if _NND.search(crest):
                    nnd_tables.add(t)
                out.append(("WARN", "ADD COLUMN with inline UNIQUE/PRIMARY KEY builds an index under ACCESS EXCLUSIVE — add the column, CREATE UNIQUE INDEX CONCURRENTLY, then ADD CONSTRAINT … USING INDEX"))
            elif re.search(r"\bprimary key\b", crest):
                credit_pk(t, [name])
                out.append(("WARN", "ADD COLUMN with inline UNIQUE/PRIMARY KEY builds an index under ACCESS EXCLUSIVE — add the column, CREATE UNIQUE INDEX CONCURRENTLY, then ADD CONSTRAINT … USING INDEX"))
            if re.search(r"\bcheck\s*\(", crest):
                out.append(("WARN", "ADD COLUMN with inline CHECK scans the whole table under ACCESS EXCLUSIVE — add the column, then ADD CONSTRAINT … CHECK … NOT VALID + VALIDATE"))
            rewrite = is_identity(crest) or is_stored_generated(crest) or base in SERIALS
            if rewrite:
                out.append(("WARN", f"ADD COLUMN {san(name)} (identity / generated stored / serial) rewrites the whole table under ACCESS EXCLUSIVE — add a nullable column + backfill instead"))
            dm = re.search(r"\bdefault\b", crest)
            dflt = crest[dm.end():] if dm else ""
            em = _DEFAULT_END.search(blank_parens(dflt)) if dm else None
            if em:  # the default ends where the next column constraint starts
                dflt = dflt[: em.start()]
            if dm and re.search(VOLATILE_DEFAULTS, dflt):
                out.append(("WARN", "ADD COLUMN DEFAULT <volatile>() (clock_timestamp/random/uuid/nextval…) rewrites the table under ACCESS EXCLUSIVE — add nullable, then SET DEFAULT, then backfill"))
            elif dm and re.search(STABLE_DEFAULTS, dflt):
                fn = re.sub(r"\s+", "", re.search(STABLE_DEFAULTS, dflt).group(1))
                out.append(("WARN", f"ADD COLUMN DEFAULT {fn}: stamps every existing row with the migration time — add nullable, then SET DEFAULT, backfill real values"))
            elif dm and has_unknown_call(dflt):
                out.append(("WARN", "ADD COLUMN DEFAULT <function>() may rewrite the table under ACCESS EXCLUSIVE if the function is volatile — add nullable, then SET DEFAULT, then backfill"))
            if has_not_null(crest) and not rewrite:
                if dm:
                    out.append(("WARN", "ADD COLUMN NOT NULL DEFAULT assigns the default to ALL existing rows — is that value true for history?"))
                else:
                    out.append(("WARN", "ADD COLUMN NOT NULL without DEFAULT fails on a non-empty table (fine only if the table is empty)"))
            return out
        cm = re.match(rf"alter (?:column )?(?!constraint\b)({IDENT})\s+", act, re.I)
        if cm:
            col, tail = norm(cm.group(1)), al[cm.end():]
            tm = re.match(r"(?:set data )?type\s+(.*)", tail)
            if tm:
                typ = re.split(r"\s(?:using|collate)\b", " " + tm.group(1), maxsplit=1)[0]
                base = full = ""
                if typ.strip():
                    base, full = canon_type(typ.strip())
                if base in ("text", "varchar") and "[" not in full and not re.search(r"\susing\b", " " + tm.group(1)):
                    out.append(("INFO", "ALTER COLUMN TYPE text/varchar(n): no rewrite only if widening from varchar/text (the old type is unknown statically; any other old type rewrites under ACCESS EXCLUSIVE — use expand/contract)"))
                else:
                    out.append(("WARN", "ALTER COLUMN TYPE usually rewrites the table under ACCESS EXCLUSIVE — use expand/contract"))
                if typ.strip():
                    type_checks(t, col, cm.group(1), base, full)
            elif re.match(r"(set data )?type\b", tail):
                out.append(("WARN", "ALTER COLUMN TYPE usually rewrites the table under ACCESS EXCLUSIVE — use expand/contract"))
            elif re.match(r"set not null\b", tail) and not any(
                (t, cn) in validated for cn in nn_checks.get((t, col), ())
            ):
                out.append(("WARN", "SET NOT NULL scans under ACCESS EXCLUSIVE unless a validated CHECK (col IS NOT NULL) exists (PG12+)"))
            return out
        rm = re.match(rf"rename (?:(column) )?(?!constraint\b)(?:({IDENT}) )?to ({IDENT})", act, re.I)
        if rm:
            if rm.group(1) is None and rm.group(2) is None:
                if t in created_here:
                    created_here.add(norm(rm.group(3)))
                out.append(("WARN", "RENAME TO (table) breaks running app code — expand/contract or a view shim"))
            else:
                out.append(("WARN", "RENAME breaks running app code — expand/contract or a view shim"))
        elif re.match(r"set (tablespace|logged|unlogged)\b", al):
            out.append(("WARN", "SET TABLESPACE / SET LOGGED / SET UNLOGGED rewrites the table under ACCESS EXCLUSIVE"))
        elif re.match(r"attach partition\b", al):
            part_parents.add(t)
            out.append(("WARN", "ATTACH PARTITION scans the new partition under ACCESS EXCLUSIVE unless a validated CHECK matching its bounds exists (and scans any DEFAULT partition)"))
        elif re.match(r"detach partition\b", al):
            part_parents.add(t)
            if not re.search(r"\bconcurrently\b", al):
                out.append(("WARN", "DETACH PARTITION without CONCURRENTLY takes ACCESS EXCLUSIVE on the parent — use DETACH … CONCURRENTLY (PG14+; impossible with a DEFAULT partition; not in a txn)"))
            elif in_txn:
                txn_hazard(t, "DETACH PARTITION … CONCURRENTLY")
        return out

    def lock_ok():
        return lock_session or lock_local

    def need_lock(verb, table="-"):
        if not lock_ok():
            add("WARN", table, f"{verb} without a preceding nonzero `SET lock_timeout` — lock queueing can stall all traffic")

    def lock_on(value):
        v = value.strip().strip("'\"").strip().lower()
        num = re.match(r"\d+(?:\.\d+)?", v)
        return bool(num) and float(num.group()) > 0

    for src, s, prag, sline in stmts:
        low = s.lower()
        cur[0] = prag
        cur_ln[0] = sline
        if prag is not None and re.match(r"(begin|start transaction|commit|end|rollback|abort|savepoint|release)\b", low):
            cur[0] = None  # transaction control has nothing to suppress
            add("WARN", "-", "`-- ddl-lint: ignore` is not followed by a statement, so it suppresses nothing")

        # -- transactions and lock_timeout (positional)
        chain = bool(re.search(r"\band chain\b", low))
        if re.match(r"(begin|start transaction)\b", low) and not re.match(r"begin atomic\b", low):
            if not in_txn:
                lock_snap = lock_session
            in_txn = True
            txn_nv.clear()
            savepoints.clear()
        elif re.match(r"(commit|end)\b", low) and not re.match(r"commit prepared\b", low):
            lock_local = False
            txn_nv.clear()
            savepoints.clear()
            if chain:  # COMMIT AND CHAIN: a new transaction starts at once
                lock_snap = lock_session
            else:
                in_txn = False
        elif re.match(r"prepare transaction\b", low):  # the transaction is detached from this session
            in_txn, lock_local = False, False
            txn_nv.clear()
            savepoints.clear()
        elif re.match(r"(rollback|abort)\b", low) and not re.match(r"rollback( work| transaction)? to\b", low):
            if in_txn:
                lock_session = lock_snap  # a rolled-back SET does not survive
            lock_local = False
            txn_nv.clear()
            savepoints.clear()
            if chain:  # ROLLBACK AND CHAIN: a new transaction starts at once
                lock_snap = lock_session
            else:
                in_txn = False
        sp = re.match(rf"savepoint\s+({IDENT})", s, re.I)
        if sp:
            savepoints[norm(sp.group(1))] = (lock_session, lock_local)
        sp = re.match(rf"rollback(?: work| transaction)? to (?:savepoint )?({IDENT})", s, re.I)
        if sp and norm(sp.group(1)) in savepoints:  # ROLLBACK TO restores the settings as of the SAVEPOINT
            name = norm(sp.group(1))
            lock_session, lock_local = savepoints[name]
            keep = {}
            for k, v in savepoints.items():
                keep[k] = v
                if k == name:
                    break
            savepoints.clear()
            savepoints.update(keep)
        sp = re.match(rf"release (?:savepoint )?({IDENT})", s, re.I)
        if sp:
            savepoints.pop(norm(sp.group(1)), None)
        m = re.match(r"set (session |local )?lock_timeout\s*(?:=|to)\s*(.*)", src, re.I | re.S)
        sc = re.match(r"select\s+(?:pg_catalog\s*\.\s*)?set_config\s*\(\s*'lock_timeout'\s*,\s*'([^']*)'\s*,\s*(true|false)\s*\)", src, re.I)
        if m:
            on = lock_on(m.group(2))
            if (m.group(1) or "").strip().lower() == "local":
                lock_local = on and in_txn
            else:
                lock_session = on
        elif sc:
            if sc.group(2).lower() == "true":
                lock_local = lock_on(sc.group(1)) and in_txn
            else:
                lock_session = lock_on(sc.group(1))
        elif re.match(r"reset (lock_timeout|all)\b", low):
            lock_session = lock_local = False

        # -- CREATE TABLE
        m = re.match(rf"create (?:(temp|temporary|unlogged) )?table (if not exists )?({QNAME})\s*", s, re.I)
        if m and (m.group(1) or "").lower() not in ("temp", "temporary"):
            t = norm(m.group(3))
            rest = s[m.end():]
            rec(("create", t), cur[0])
            if not m.group(2):
                created_here.add(t)
            if re.match(r"(\([^()]*\)\s*)?(with\s*\([^()]*\)\s*)?as\b", rest, re.I) or re.match(r"of\b", rest, re.I):
                continue  # CTAS / typed table: columns and keys come from elsewhere
            is_part_of = bool(re.match(r"partition of\b", rest, re.I))
            pk_at = 0 if is_part_of or not rest.startswith("(") else paren_span(rest, 0)
            if is_part_of:  # PARTITION OF parent FOR VALUES ... [PARTITION BY ...] (sub-partitioned)
                po = re.match(rf"partition of ({QNAME})", rest, re.I)
                if po:
                    part_parents.add(norm(po.group(1)))
                pm = re.search(r"\bpartition by \w+\s*\(", rest, re.I)
                ks = pm.end() - 1 if pm else None
            else:
                pm = re.match(r"\s*partition by \w+\s*\(", rest[pk_at:], re.I)
                ks = pk_at + pm.end() - 1 if pm else None
            if ks is not None:
                key = []
                for part in split_top(rest[ks + 1 : paren_span(rest, ks) - 1]):
                    if part.lstrip().startswith("("):  # `((at))` is the simple column `at`: peel parens around a lone identifier
                        part = part.lstrip()
                        end = paren_span(part, 0)
                        core = part[:end]
                        for _ in range(8):  # bounded: stays linear on pathological nesting
                            if not core.endswith(")"):
                                break
                            core = core[1:-1].strip()
                            cm2 = re.fullmatch(rf"({IDENT})(?:\s+collate\s+{QNAME})?", core, re.I)
                            if cm2:  # lone identifier, optionally with its own COLLATE inside the parens
                                part = cm2.group(1) + " " + part[end:]
                                break
                            if not (core.startswith("(") and paren_span(core, 0) == len(core)):
                                break
                    km = re.match(rf"({IDENT})(?:\s+collate\s+{QNAME})?(?:\s+{QNAME})?\s*$", part, re.I)
                    if km and "(" not in part:
                        key.append(norm(km.group(1)))
                    else:
                        key = None
                        break
                partitioned[t] = key
            if is_part_of:
                continue
            body = rest[1 : pk_at - 1] if pk_at else ""
            cols_seen = set()
            skip_pk = False
            has_like = False
            has_currency = None
            for item in split_top(body):
                il = item.lower()
                cm = re.match(rf"{CON_PREFIX}primary key\s*\(", il)
                if cm or re.match(rf"{CON_PREFIX}primary key\b", il):
                    cols = col_list(paren_after(item, 0) or "") if cm else None
                    credit_pk(t, cols)
                    continue
                if re.match(rf"{CON_PREFIX}unique\b", il):
                    inner = paren_after(item, 0)
                    if _NND.search(blank_parens(il)):
                        nnd_tables.add(t)
                    if inner is not None:
                        cl = col_list(inner)
                        indexed_prefixes.setdefault(t, []).append(cl)
                        check_unique_vs_partition(t, cl)
                    continue
                if re.match(rf"{CON_PREFIX}foreign key\b", il):
                    inner = paren_after(item, 0)
                    if inner is not None:
                        fk_cols.append((t, col_list(inner), cur[0], cur_ln[0]))
                    continue
                if re.match(r"like\b", il):
                    has_like = True
                    if re.search(r"\bincluding (all|indexes)\b", il):  # INCLUDING CONSTRAINTS copies no PK
                        skip_pk = True
                    continue
                xm = re.match(rf"{CON_PREFIX}exclude\b", item, re.I)
                if xm:
                    ep = exclude_prefix(item[xm.end() - len("exclude"):])
                    if ep:
                        indexed_prefixes.setdefault(t, []).append(ep)
                    continue
                if re.match(r"(constraint|check|exclude)\b", il):
                    continue
                col = parse_column(item)
                if not col:
                    continue
                name, base, full, crest, raw = col
                cols_seen.add(name)
                if re.search(r"\bprimary key\b", crest):
                    credit_pk(t, [name])
                if is_identity(crest) and t in partitioned:
                    add("INFO", t, f"{san(name)}: identity column on a partitioned table — before PG17, identity is not propagated to partitions: inserts addressed directly to a partition fail; inserts through the parent work")
                if re.search(r"\bunique\b", crest):
                    indexed_prefixes.setdefault(t, []).append([name])
                    if _NND.search(crest):
                        nnd_tables.add(t)
                    check_unique_vs_partition(t, [name])
                if re.search(r"\breferences\b", crest):
                    fk_cols.append((t, [name], cur[0], cur_ln[0]))
                type_checks(t, name, raw, base, full)
                if base in SERIALS:
                    add("INFO", t, f"{san(name)}: serial — prefer `bigint GENERATED ALWAYS AS IDENTITY`")
                if is_money(raw) and base in ("numeric", "bigint", "int", "smallint"):
                    if has_currency is None:
                        has_currency = any(re.search(r"(^|_)currency", c) for c in _column_names(body))
                    if not has_currency:
                        add("WARN", t, f"{san(name)}: money column but table has no currency column")
            table_cols[t] = cols_seen
            if "tenant_id" in cols_seen:
                tenant_tables.add(t)
                rec(("tenant", t), cur[0])
            if not skip_pk:
                pk_pending.append((t, has_like, (m.group(1) or "").lower() == "unlogged", cur[0], cur_ln[0]))
            if "created_at" not in {snake(c) for c in cols_seen} and not skip_pk and not has_like:
                add("INFO", t, "no created_at column")
            continue

        m = re.match(rf"create materialized view (?:if not exists )?({QNAME})", s, re.I)
        if m:
            created_here.add(norm(m.group(1)))
            continue

        # -- CREATE INDEX
        m = re.match(rf"create (unique )?index (concurrently )?(?:if not exists )?(?:{IDENT} )?on (only )?({QNAME})\s*(?:using {IDENT}\s*)?\(", s, re.I)
        if m:
            t = norm(m.group(4))
            inner = s[m.end():paren_span(s, m.end() - 1) - 1]
            indexed_prefixes.setdefault(t, []).append(col_list(inner))
            if m.group(1) and _NND.search(blank_parens(s[paren_span(s, m.end() - 1):])):
                nnd_tables.add(t)
            if m.group(2) and in_txn:
                txn_hazard(t, "CREATE INDEX CONCURRENTLY")
            if m.group(2) and t in partitioned:
                add("ERROR", t, "CREATE INDEX CONCURRENTLY on a partitioned table fails — CREATE INDEX ON ONLY parent, CIC each partition, then ALTER INDEX … ATTACH PARTITION")
            if not m.group(2) and t not in created_here:
                need_lock("CREATE INDEX", t)
            if not m.group(2) and t not in partitioned and t not in created_here:
                if m.group(3):
                    add("INFO", t, "CREATE INDEX ON ONLY: instant on a partitioned parent (then CIC + ATTACH per partition); on a plain table it blocks writes — use CONCURRENTLY there")
                else:
                    add("WARN", t, "CREATE INDEX without CONCURRENTLY — blocks writes on a populated table (fine for brand-new tables)")
            continue

        if re.match(r"create type .* as enum\b", low):
            add("INFO", "-", "PG enum — values can't be removed/reordered easily; consider text + CHECK or lookup table")
            continue

        m = re.match(rf"create (?:or replace )?(?:constraint )?trigger {IDENT}\s+(?:before|after|instead of)\s.*?\bon\s+({QNAME})", s, re.I)
        if m:
            t = norm(m.group(1))
            if t not in created_here:
                need_lock("CREATE TRIGGER", t)
            continue

        # -- ALTER TABLE, one action at a time
        m = re.match(rf"alter table (?:if exists )?(?:only )?(?:if exists )?({QNAME})(?:\s*\*)?\s+", s, re.I)
        if m and not re.match(r"alter table all\b", low):
            t = norm(m.group(1))
            existing = t not in created_here
            if existing:
                need_lock("ALTER TABLE", t)
            stmt_nv.clear()
            for act in split_top(s[m.end():]):
                for level, msg in alter_action(t, act):
                    if existing:  # new, empty table in this file: lock/rewrite hazards don't apply
                        add(level, t, msg)
            continue

        # -- other statements on (possibly) existing tables
        if re.match(r"alter index (?:if exists )?(?:{q}\s+set tablespace\b|all in tablespace\b)".format(q=QNAME), s, re.I):
            add("WARN", "-", "ALTER INDEX … SET TABLESPACE rewrites the index under ACCESS EXCLUSIVE (on the index) — queries that use it block until the copy finishes; build a new index CONCURRENTLY in the target tablespace and drop the old one")
            need_lock("ALTER INDEX … SET TABLESPACE")
        if in_txn and re.match(r"call\b", low):
            add("INFO", "-", "CALL inside a transaction block: a procedure that COMMITs will fail")
        m = re.match(rf"vacuum (?:\(([^)]*)\)|(full)\b)", low)
        if m and (m.group(2) or re.search(r"\bfull\b", m.group(1) or "")):
            vt = ", ".join(table_list(re.sub(r"^(?:(?:full|freeze|verbose|analyze|analyse)\s+)+", "", s[m.end():].strip(), flags=re.I))) or "-"
            add("WARN", vt, "VACUUM FULL rewrites the table under ACCESS EXCLUSIVE — use pg_repack / pg_squeeze on live tables")
            need_lock("VACUUM FULL", vt)
        elif re.match(r"cluster\b", low):
            cm_ = re.match(rf"cluster\s+(?:\(([^)]*)\)\s*|verbose\s+)?(?!using\b)({QNAME})", s, re.I)
            ct = norm(cm_.group(2)) if cm_ else "-"
            add("WARN", ct, "CLUSTER rewrites the table under ACCESS EXCLUSIVE — use pg_repack on live tables")
            need_lock("CLUSTER", ct)
        elif re.match(r"reindex\b", low):
            rm_ = re.match(rf"reindex\s*(?:\([^)]*\)\s*)?(table|index)\s+(?:concurrently\s+)?({QNAME})", s, re.I)
            rt = norm(rm_.group(2)) if rm_ else "-"
            if not re.search(r"\bconcurrently\b", low):
                add("WARN", rt, "REINDEX without CONCURRENTLY — ACCESS EXCLUSIVE on the index blocks reads that consider it; use REINDEX … CONCURRENTLY (PG12+)")
                need_lock("REINDEX", rt)
            elif in_txn:
                txn_hazard(rt, "REINDEX … CONCURRENTLY")
        m = re.match(r"refresh materialized view (concurrently )?(" + QNAME + ")", s, re.I)
        if m and not m.group(1) and norm(m.group(2)) not in created_here:
            add("WARN", norm(m.group(2)), "REFRESH MATERIALIZED VIEW without CONCURRENTLY takes ACCESS EXCLUSIVE and blocks reads for the whole refresh — use CONCURRENTLY (needs a unique index)")
            need_lock("REFRESH MATERIALIZED VIEW", norm(m.group(2)))
        m = re.match(r"truncate (?:table )?", s, re.I)
        if m:
            tabs = [x for x in table_list(s[m.end():]) if x not in created_here]
            for x in tabs:
                add("WARN", x, "TRUNCATE takes ACCESS EXCLUSIVE and deletes all rows — confirm intent and take a backup")
            if tabs:
                need_lock("TRUNCATE")
        m = re.match(r"drop table (?:if exists )?", s, re.I)
        if m:
            tabs = [x for x in table_list(s[m.end():]) if x not in created_here]
            for x in tabs:
                add("WARN", x, "DROP TABLE takes ACCESS EXCLUSIVE and is irreversible — confirm nothing reads it and take a backup")
            if tabs:
                need_lock("DROP TABLE")
        m = re.match(r"lock (?:table )?(?:only )?", s, re.I)
        if m and not re.search(r"\bnowait\b", low):
            if [x for x in table_list(s[m.end():]) if x not in created_here]:
                need_lock("LOCK TABLE")
        dml = find_dml(low)
        if dml:
            kind, off = dml
            low2 = low[off:]
            b = blank_parens(low2)
            wm = re.search(r"\bwhere\b", b)
            cond = low2[wm.end():] if wm else ""
            tm = re.match(rf"(?:update|delete from)\s+(?:only\s+)?({QNAME})", low2)
            tt = norm(tm.group(1)) if tm else "-"
            if not wm or re.match(r"\s*(\(\s*)?(true|1\s*=\s*1)(\s*\))?\s*(returning\b.*)?$", cond):
                if kind == "update":
                    add("WARN", tt, "UPDATE without WHERE — unbatched backfill holds locks and bloats; batch it")
                else:
                    add("WARN", tt, "DELETE without WHERE — one huge transaction that locks every row and bloats; batch it (or TRUNCATE deliberately)")
            else:
                if tt not in created_here and not _bounded(low2) and not _point_update(cond):
                    add("INFO", tt, "unbatched UPDATE/DELETE on existing table — batch it (see backfill recipe)")
        if re.match(r"drop index (?!concurrently)", low):
            add("WARN", "-", "DROP INDEX without CONCURRENTLY")
        elif re.match(r"drop index concurrently\b", low) and in_txn:
            txn_hazard("-", "DROP INDEX CONCURRENTLY")

    cur[0] = None
    for t, like, unlogged, sp, ln in pk_pending:
        if t in has_pk:
            continue
        if t in partitioned and partitioned[t] is None:
            add("INFO", t, "no PRIMARY KEY (impossible: partition key is an expression — partition by a plain column if rows need a key)", sp, ln)
        elif like:
            add("INFO", t, "no PRIMARY KEY (LIKE without INCLUDING INDEXES/ALL copies none — fine for a staging table you ATTACH; add one if it stays standalone)", sp, ln)
        elif unlogged:
            add("INFO", t, "no PRIMARY KEY (UNLOGGED table: fine for a staging buffer; add one if it holds data you query or keep)", sp, ln)
        elif t in nnd_tables:
            add("INFO", t, "no PRIMARY KEY (UNIQUE NULLS NOT DISTINCT stands in; note: no replica identity for logical replication unless REPLICA IDENTITY USING INDEX)", sp, ln)
        else:
            add("WARN", t, "no PRIMARY KEY (add one, or say where it is added — it may come from a later migration file)", sp, ln)
    for t in sorted(has_pk & set(partitioned)):
        key = partitioned[t]
        sp, ln = sups.get(("create", t)), origin_ln.get(("create", t))
        if key is None:
            add("ERROR", t, "PRIMARY KEY is not allowed when the partition key is an expression — Postgres rejects it; partition by a plain column", sp, ln)
        elif t in pk_cols_by_table and not set(key) <= set(pk_cols_by_table[t]):
            add("ERROR", t, f"PRIMARY KEY must include partition key {fmt_key(key)}", sp, ln)
    has_cur = {}  # table -> has a currency column (computed once per table)
    for t, name, sp, ln in pending_currency:
        if t not in has_cur:
            has_cur[t] = any(re.search(r"(^|_)currency", c) for c in table_cols.get(t, ()))
        if not has_cur[t]:
            add("WARN", t, f"{san(name)}: money column but table has no currency column", sp, ln)

    prefix_sets = {}  # table -> every leading-column prefix of every index/PK/UNIQUE (capped at PG's 32-key limit)
    for t, lists in indexed_prefixes.items():
        prefix_sets[t] = {tuple(p[:k]) for p in lists for k in range(1, min(len(p), 32) + 1)}
    for t, cols, sp, ln in fk_cols:
        # covered if an index leads with the FK cols; for 3+ col FKs, leading all-but-last is selective enough
        need = cols if len(cols) < 3 else cols[:-1]
        if need and tuple(need) not in prefix_sets.get(t, ()):
            add("WARN", t, f"FK ({san(', '.join(cols))}) has no index with those leading columns (OK for tiny reference tables never deleted from — say so)", sp, ln)

    for t in sorted(tenant_tables - rls_enabled - rls_forced):
        add("WARN", t, "has tenant_id but no ENABLE/FORCE ROW LEVEL SECURITY in this file", sups.get(("tenant", t)), origin_ln.get(("tenant", t)))
    for t in sorted(rls_forced - rls_enabled):
        add("WARN", t, "FORCE without ENABLE: RLS is off — add ENABLE ROW LEVEL SECURITY", sups.get(("force", t)), origin_ln.get(("force", t)))
    for t in sorted(rls_enabled - rls_forced):
        add("WARN", t, "RLS enabled without FORCE ROW LEVEL SECURITY — table owner bypasses policies", sups.get(("rlsen", t)), origin_ln.get(("rlsen", t)))
    for (t, cn), sp in not_valid.items():
        if (t, cn) not in validated:
            add("WARN", t, f"constraint {san(cn)} added NOT VALID but never VALIDATEd in this file — plan the VALIDATE step", sp, nv_ln.get((t, cn)))

    return ([(lvl, t, msg, n, sorted(lns)) for (lvl, t, msg), (n, lns) in findings.items()],
            suppressed[0], nosup[0])


def _column_names(body):
    names = []
    for item in split_top(body):
        col = parse_column(item) if not re.match(r"(constraint|primary|unique|foreign|check|exclude|like)\b", item, re.I) else None
        if col:
            names.append(col[0])
    return names


_BOMS = ((b"\xff\xfe\x00\x00", "utf-32"), (b"\x00\x00\xfe\xff", "utf-32"),
         (b"\xff\xfe", "utf-16"), (b"\xfe\xff", "utf-16"))


def decode_input(raw):
    """Bytes -> (text, None) or (None, reason). UTF-8 (BOM optional) and BOM-marked UTF-16/32 are accepted.

    Anything else (NUL bytes without a BOM, invalid UTF-8) is refused rather than decoded lossily: a lossy
    decode could hide a finding. CRLF and lone CR line ends become LF, so a CR-only file keeps its line
    structure (otherwise a `--` comment would swallow the rest of the file)."""
    text = None
    for bom, enc in _BOMS:
        if raw.startswith(bom):
            try:
                text = raw.decode(enc)
            except UnicodeDecodeError:
                return None, f"not valid {enc.upper()} text"
            break
    else:
        if b"\x00" in raw:
            return None, "not UTF-8 text (contains NUL bytes; UTF-16/32 file without a BOM?) — convert it to UTF-8"
        try:
            text = raw.decode("utf-8-sig")
        except UnicodeDecodeError as e:
            return None, f"not UTF-8 text (invalid byte at offset {e.start}) — convert it to UTF-8"
    return text.replace("\r\n", "\n").replace("\r", "\n"), None


def _fmt_lines(lns, limit=12):
    shown = ",".join(str(x) for x in lns[:limit])
    return shown + (",…" if len(lns) > limit else "")


def main(argv):
    strict, paths, opts_done, implicit_txn = False, [], False, True
    if any(a in ("-h", "--help") for a in argv[: argv.index("--") if "--" in argv else len(argv)]):
        print(__doc__)
        return 0
    for a in argv:
        if opts_done or a == "-" or not a.startswith("-"):
            paths.append(a)
        elif a == "--":
            opts_done = True
        elif a == "--strict":
            strict = True
        elif a == "--no-implicit-txn":
            implicit_txn = False
        else:
            print(f"ddl_lint: unknown option {san(a, 80)} (try --help)", file=sys.stderr)
            return 2
    if not paths:
        print("ddl_lint: no input files (try --help)", file=sys.stderr)
        print("Usage: python3 -I ddl_lint.py [--strict] [--no-implicit-txn] [--] schema.sql [more.sql ...]", file=sys.stderr)
        print("       python3 -I ddl_lint.py [options] -        (read SQL from stdin)", file=sys.stderr)
        return 2
    if paths.count("-") > 1:
        print("ddl_lint: '-' (stdin) may be given only once", file=sys.stderr)
        return 2
    worst, unreadable = 0, False
    order = {"ERROR": 0, "WARN": 1, "INFO": 2}
    totals = {k: 0 for k in order}
    for p in paths:
        sp = "<stdin>" if p == "-" else san(p, 200)
        try:
            if p == "-":
                if sys.stdin is None:
                    raise OSError(0, "stdin is closed")
                try:
                    raw = sys.stdin.buffer.read()
                except ValueError:
                    raise OSError(0, "stdin is closed")
            else:
                with open(p, "rb") as fh:
                    raw = fh.read()
        except OSError as e:
            print(f"{sp}: cannot read: {san(e.strerror or e, 120)}", file=sys.stderr)
            unreadable = True
            continue
        text, bad = decode_input(raw)
        if text is None:
            print(f"{sp}: cannot read: {bad}", file=sys.stderr)
            unreadable = True
            continue
        findings, nsup, nnosup = lint(text, implicit_txn)
        for level, table, msg, n, lns in sorted(findings, key=lambda f: (order[f[0]], f[4][0] if f[4] else 0)):
            where = f"{sp}:{lns[0]}:" if lns else f"{sp}:"
            rep_ = ""
            if n > 1:
                rep_ = f" (×{n}, lines {_fmt_lines(lns)})" if len(lns) > 1 else f" (×{n})"
            print(f"{where} {level:5} [{table}] {msg}{rep_}")
            if level == "ERROR" or (strict and level == "WARN"):
                worst = 1
        counts = {k: sum(f[3] for f in findings if f[0] == k) for k in order}
        for k in order:
            totals[k] += counts[k]
        tail = f", {nsup} suppressed" if nsup else ""
        if nnosup:
            tail += f", {nnosup} ERROR(s) under a pragma still reported (not suppressible)"
        print(f"{sp}: {counts['ERROR']} error(s), {counts['WARN']} warning(s), {counts['INFO']} info{tail}")
    if len(paths) > 1:
        print(f"total: {totals['ERROR']} error(s), {totals['WARN']} warning(s), {totals['INFO']} info in {len(paths)} files")
    return 2 if unreadable else worst


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
