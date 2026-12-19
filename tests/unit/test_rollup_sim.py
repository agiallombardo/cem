"""Simulation of the daily rollup over an in-memory model of the database (no database).

The REAL ``rollup_table``, ``select_days``, ``_build_full_days``, ``_run_targets``, ``_build_target``,
``_keep_progress`` and ``plan_targets`` run unchanged; only the I/O seams are replaced by :class:`FakeDb`
(``day_state``, the rebuild queue, an oracle that says which builds fail). Multi-pass runs of the
``ticket_daily`` table check the invariants of the failed-day design:

* I1 (metamorphic): waiting days never change what a pass does before its waiting phase.
* I2: yesterday is the first build of every pass unless it is waiting.
* I3: under a systemic failure a pass makes at most two failing builds; a complete day never turns
  ``building`` or disappears.
* I4: nothing is lost: every day (and every identity-day) that needs a rebuild is waiting, covered by an
  unclaimed queue row, or a gap inside the start the next pass resolves.
* I5: liveness within a bound, then full convergence once the failures are fixed.
* I6: promoted days follow the same path (covered by I4 and the deterministic tests).
"""

from __future__ import annotations

import random
from collections import Counter
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import product
from typing import Any

import pytest

from cem.config import Settings
from cem.summary import rollup
from cem.summary.rollup import QueueRow, TableResult

SPEC = rollup.TABLES["ticket_daily"]
ALL_DAY, DAY, NOID = "ticket_all_day", "ticket_day", "ticket_noid_day"
FIRST = date(2026, 10, 1)  # the first record's day
NOW = datetime(2026, 1, 1, tzinfo=UTC)


def day_of(offset: int) -> date:
    return FIRST + timedelta(days=offset)


@dataclass
class Row:
    rid: int
    scope: str
    ident: int | None
    from_day: date | None
    processed: bool = False


class FakeDb:
    """``summary.day_state`` and ``summary.rebuild_queue`` of one table, plus the failure oracle and the truth
    (which days and identity-days still need a rebuild)."""

    def __init__(self, today: date) -> None:
        self.first_record = FIRST
        self.today = today
        self.state: dict[date, tuple[str, bool]] = {}  # day -> (status, has completed_at)
        self.queue: list[Row] = []
        self.next_id = 1
        self.full_fail: dict[date, int | None] = {}  # None: always; k: the first k attempts
        self.pair_fail: dict[tuple[int | None, date], int | None] = {}
        self.all_fail = False
        self.full_attempts: Counter[date] = Counter()
        self.pair_attempts: Counter[tuple[int | None, date]] = Counter()
        self.turn = 0
        self.dirty_days: set[date] = set()
        self.dirty_pairs: set[tuple[int | None, date]] = set()
        self.builds: list[tuple[Any, ...]] = []  # ("full", day, ok) / ("target", ident, day, ok)
        self.ops: list[tuple[Any, ...]] = []  # ("claim", ids) / ("cont", scope, ident, from_day)
        self.violations: list[str] = []
        self.events: list[tuple[str, str, dict[str, Any]]] = []

    # ---- the model -----------------------------------------------------------------------------

    def clone(self) -> FakeDb:
        c = FakeDb(self.today)
        c.state = dict(self.state)
        c.queue = [Row(r.rid, r.scope, r.ident, r.from_day, r.processed) for r in self.queue]
        c.next_id = self.next_id
        c.full_fail = dict(self.full_fail)
        c.pair_fail = dict(self.pair_fail)
        c.all_fail = self.all_fail
        c.full_attempts = Counter(self.full_attempts)
        c.pair_attempts = Counter(self.pair_attempts)
        c.turn = self.turn
        return c

    def reset_trace(self) -> None:
        self.builds, self.ops, self.events = [], [], []

    def is_complete(self, d: date) -> bool:
        return self.state.get(d) == ("complete", True)

    def is_waiting(self, d: date) -> bool:
        return d in self.state and not self.is_complete(d)

    def unclaimed(self) -> list[Row]:
        return [r for r in self.queue if not r.processed]

    def resolve_start(self, queue_from: list[date | None]) -> date:
        """Mirrors ``_resolve_start`` (no configured start)."""
        if not self.state:
            return self.first_record
        start = min(self.state)
        if None in queue_from:
            start = self.first_record
        older = [d for d in queue_from if d is not None and d < start]
        if older:
            start = min(start, max(min(older), self.first_record))
        return start

    def add_row(self, scope: str, ident: int | None, from_day: date | None) -> Row:
        row = Row(self.next_id, scope, ident, from_day)
        self.next_id += 1
        self.queue.append(row)
        return row

    def _fails(self, table: dict[Any, int | None], attempts: Counter[Any], key: Any) -> bool:
        attempts[key] += 1
        if self.all_fail:
            return True
        if key not in table:
            return False
        k = table[key]
        return k is None or attempts[key] <= k

    # ---- the truth: what still needs a rebuild --------------------------------------------------

    def yesterday(self) -> date:
        return self.today - timedelta(days=1)

    def _span(self, from_day: date | None) -> list[date]:
        lo = self.first_record if from_day is None else max(from_day, self.first_record)
        return [lo + timedelta(days=i) for i in range((self.yesterday() - lo).days + 1)]

    def inject_all(self, from_day: date | None) -> None:
        self.add_row(ALL_DAY, None, from_day)
        self.dirty_days.update(self._span(from_day))

    def inject_id(self, ident: int | None, from_day: date | None) -> None:
        self.add_row(NOID if ident is None else DAY, ident, from_day)
        self.dirty_pairs.update((ident, d) for d in self._span(from_day))

    def advance(self, n: int = 1) -> None:
        old = self.yesterday()
        self.today += timedelta(days=n)
        self.dirty_days.update(
            old + timedelta(days=i) for i in range(1, (self.yesterday() - old).days + 1)
        )


CUR: list[FakeDb] = []


def cur() -> FakeDb:
    return CUR[-1]


class Recorder:
    def _rec(self, level: str) -> Any:
        def f(event: str, **kw: Any) -> None:
            cur().events.append((level, event, kw))

        return f

    def __init__(self) -> None:
        self.info = self._rec("info")
        self.warning = self._rec("warning")
        self.error = self._rec("error")
        self.debug = self._rec("debug")


class FakeConn:
    async def execute(self, stmt: Any, params: dict[str, Any] | None = None) -> None:
        sql = str(stmt)
        assert "INSERT INTO summary.rebuild_queue" in sql, sql
        assert params is not None
        db = cur()
        db.add_row(params["scope"], params.get("sid"), params["d"])
        db.ops.append(("cont", params["scope"], params.get("sid"), params["d"]))


@asynccontextmanager
async def fake_transaction(engine: Any, actor: str, **kw: Any) -> AsyncIterator[FakeConn]:
    yield FakeConn()


async def f_read_queue(engine: Any, spec: Any) -> list[QueueRow]:
    return [
        QueueRow(r.rid, r.scope, r.ident, r.from_day)
        for r in cur().unclaimed()
        if r.scope in spec.scopes
    ]


async def f_read_state(
    engine: Any, spec: Any, starts: Any, queue: list[QueueRow], settings: Settings
) -> tuple[date | None, dict[date, datetime | None]]:
    db = cur()
    start = settings.rollup_start_date or db.resolve_start([r.from_day for r in queue])
    return start, {d: (NOW if db.is_complete(d) else None) for d in db.state}


async def f_ensure_rows(engine: Any, spec: Any, days: list[date]) -> None:
    db = cur()
    for d in days:
        db.state.setdefault(d, ("building", False))


async def f_mark_waiting(engine: Any, spec: Any, days: list[date]) -> None:
    db = cur()
    for d in days:
        db.state[d] = (db.state[d][0] if d in db.state else "building", False)


def _claim_ids(db: FakeDb, ids: list[int]) -> None:
    wanted = set(ids)
    for r in db.queue:
        if r.rid in wanted:
            r.processed = True
    db.ops.append(("claim", tuple(sorted(ids))))


async def f_claim_all_day(engine: Any, spec: Any, ids: list[int], cont: date | None) -> None:
    db = cur()
    if ids:
        _claim_ids(db, list(ids))
    if cont is not None:
        db.add_row(spec.all_day_scope, None, cont)
        db.ops.append(("cont", spec.all_day_scope, None, cont))


async def f_claim(conn: Any, ids: list[int]) -> None:
    _claim_ids(cur(), list(ids))


async def f_queue_continuations(
    conn: Any, items: list[tuple[str, int | None, date]], reason: str
) -> None:
    db = cur()
    for scope, ident, d in items:
        db.add_row(scope, ident, d)
        db.ops.append(("cont", scope, ident, d))


async def f_build_day(conn: Any, spec: Any, day: date) -> int:
    db = cur()
    ok = not db._fails(db.full_fail, db.full_attempts, day)
    db.builds.append(("full", day, ok))
    if not ok:
        raise ValueError(f"day {day} fails")
    db.state[day] = ("complete", True)
    db.dirty_days.discard(day)
    db.dirty_pairs.difference_update({p for p in db.dirty_pairs if p[1] == day})
    return 1


async def f_build_target_day(conn: Any, spec: Any, day: date, ident: int | None) -> int:
    db = cur()
    if not db.is_complete(day):
        db.violations.append(f"target build of the not complete day {day}")
    key = (ident, day)
    ok = not db._fails(db.pair_fail, db.pair_attempts, key)
    db.builds.append(("target", ident, day, ok))
    if not ok:
        raise ValueError(f"target {key} fails")
    db.dirty_pairs.discard(key)
    return 1


def f_next_turn(table: str) -> int:
    db = cur()
    db.turn += 1
    return db.turn - 1


@pytest.fixture(autouse=True)
def seams(monkeypatch: pytest.MonkeyPatch) -> None:
    CUR.clear()
    CUR.append(FakeDb(FIRST))
    for name, fn in {
        "log": Recorder(),
        "transaction": fake_transaction,
        "_read_queue": f_read_queue,
        "_read_state": f_read_state,
        "_ensure_rows": f_ensure_rows,
        "_mark_waiting": f_mark_waiting,
        "_claim_all_day": f_claim_all_day,
        "_claim": f_claim,
        "_queue_continuations": f_queue_continuations,
        "_build_day": f_build_day,
        "_build_target_day": f_build_target_day,
        "_next_turn": f_next_turn,
    }.items():
        monkeypatch.setattr(rollup, name, fn)


# ---- the scenario ----------------------------------------------------------------------------------


@dataclass(frozen=True)
class Params:
    L: int  # days FIRST .. FIRST + L - 1 are the history; today = FIRST + L
    lookback: int
    max_days: int
    max_target_days: int
    crossover: int
    mode: str  # first | incr | partial
    have: frozenset[int] = frozenset()  # partial: complete day offsets
    waiting: frozenset[int] = frozenset()  # incr / partial: waiting day offsets
    full_fail: tuple[tuple[int, int | None], ...] = ()
    pair_fail: tuple[tuple[int, int, int | None], ...] = ()  # (identity, offset, k)
    systemic: bool = False
    all_rows: tuple[int | None, ...] = ()
    id_rows: tuple[tuple[int | None, int | None], ...] = ()  # (identity, from offset)
    advance_every: int = 0
    late: tuple[
        tuple[int, int | str | None, int | None], ...
    ] = ()  # (pass, identity | "all", offset)
    phase_a: int = 4

    @property
    def idents(self) -> int:
        return len({i for i, _ in self.id_rows})


def settings_of(p: Params) -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        rollup_max_days=p.max_days,
        rollup_lookback_days=p.lookback,
        rollup_max_target_days=p.max_target_days,
        rollup_target_crossover=p.crossover,
    )


def offset_day(o: int | None) -> date | None:
    return None if o is None else day_of(o)


def build(p: Params) -> FakeDb:
    db = FakeDb(day_of(p.L))
    if p.mode == "incr":
        for i in range(p.L):
            db.state[day_of(i)] = ("complete", i not in p.waiting)
    elif p.mode == "partial":
        for i in p.have:
            db.state[day_of(i)] = ("complete", True)
        for i in p.waiting:
            db.state[day_of(i)] = ("building", False)
    start0 = min(db.state) if db.state else FIRST
    for i in range(p.L):
        if day_of(i) >= start0 and not db.is_complete(day_of(i)):
            db.dirty_days.add(day_of(i))
    for o, k in p.full_fail:
        db.full_fail[day_of(o)] = k
    for ident, o, k in p.pair_fail:
        db.pair_fail[(ident, day_of(o))] = k
    db.all_fail = p.systemic
    for o in p.all_rows:
        db.inject_all(offset_day(o))
    for ident, o in p.id_rows:
        db.inject_id(ident, offset_day(o))
    return db


# ---- one pass and its checks -------------------------------------------------------------------------


async def run_pass(db: FakeDb, settings: Settings) -> TableResult:
    CUR.append(db)
    try:
        return await rollup.rollup_table(None, settings, SPEC, db.today)  # type: ignore[arg-type]
    finally:
        CUR.pop()


def covers(db: FakeDb, from_day: date | None, start: date, d: date) -> bool:
    return d >= (start if from_day is None else max(from_day, start))


def check_nothing_lost(db: FakeDb, where: str) -> None:
    unclaimed = db.unclaimed()
    start = db.resolve_start([r.from_day for r in unclaimed])
    all_rows = [r for r in unclaimed if r.scope == ALL_DAY]
    yesterday = db.yesterday()
    for d in sorted(db.dirty_days):
        if d > yesterday:
            continue
        ok = d >= start and (
            db.is_waiting(d)
            or d not in db.state
            or any(covers(db, r.from_day, start, d) for r in all_rows)
        )
        assert ok, f"{where}: day {d} needs a rebuild and nothing keeps it (start {start})"
    for ident, d in sorted(db.dirty_pairs, key=lambda x: (x[0] or 0, x[1])):
        if d > yesterday or not db.is_complete(d):
            continue  # not complete: its full build covers every identity
        rows = [r for r in unclaimed if r.scope in (DAY, NOID) and r.ident == ident]
        ok = any(covers(db, r.from_day, start, d) for r in [*all_rows, *rows])
        assert ok, f"{where}: ({ident}, {d}) needs a rebuild and no unclaimed row covers it"


async def step(db: FakeDb, p: Params, settings: Settings, where: str) -> TableResult:
    waiting0 = frozenset(d for d in db.state if db.is_waiting(d))
    complete0 = frozenset(d for d in db.state if db.is_complete(d))
    status_complete0 = frozenset(d for d, (st, _) in db.state.items() if st == "complete")
    queue0 = db.unclaimed()
    start0 = db.resolve_start([r.from_day for r in queue0])
    all_from0 = [r.from_day for r in queue0 if r.scope == ALL_DAY]
    yesterday = db.yesterday()
    snap = db.clone() if waiting0 else None
    db.reset_trace()
    result = await run_pass(db, settings)
    assert not db.violations, f"{where}: {db.violations}"
    # I3: a day with status complete stays a row with status complete
    for d in status_complete0:
        assert d in db.state and db.state[d][0] == "complete", f"{where}: I3 {d} lost its status"
    if p.systemic:
        assert sum(1 for b in db.builds if not b[-1]) <= 2, (
            f"{where}: I3 more than 2 failing builds"
        )
        assert len(db.builds) <= 2
    # a day is fully built at most once per pass, a pair at most once
    full_days = [b[1] for b in db.builds if b[0] == "full"]
    assert len(full_days) == len(set(full_days)), f"{where}: a day built twice"
    # I2: yesterday goes first unless it is waiting
    if start0 <= yesterday and yesterday not in waiting0:
        wanted = (
            settings.rollup_lookback_days >= 1
            or yesterday not in complete0
            or any((start0 if f is None else max(f, start0)) <= yesterday for f in all_from0)
        )
        if wanted:
            first = db.builds[0] if db.builds else None
            assert first is not None and first[:2] == ("full", yesterday), (
                f"{where}: I2 first build {first}"
            )
    # a day left waiting without a build attempt (the day stop left it untried, a planned or a promoted one)
    # is counted in waiting_left, and the pass is capped
    attempted = {b[1] for b in db.builds if b[0] == "full"}
    untried = [d for d in db.state if db.is_waiting(d) and d not in waiting0 and d not in attempted]
    if untried:
        assert result.capped and result.waiting_left >= len(untried), (
            f"{where}: {len(untried)} untried days, waiting_left {result.waiting_left}"
        )
    # backlog_built counts the days built outside the lookback tier: the planned fresh days built older than
    # the recent tier (yesterday + lookback), every promoted day built and every waiting day built
    cutoff = db.today - timedelta(days=max(settings.rollup_lookback_days, 1))
    ok_full = [b[1] for b in db.builds if b[0] == "full" and b[-1]]
    old_ok = sum(1 for d in ok_full if d not in waiting0 and d < cutoff)  # fresh or promoted, old
    wait_ok = sum(1 for d in ok_full if d in waiting0)
    fresh_old = result.backlog_built - result.crossover_days - wait_ok
    assert max(0, old_ok - result.crossover_days) <= fresh_old <= old_ok, where
    if result.crossover_days == 0:
        assert fresh_old == old_ok, f"{where}: backlog_built {result.backlog_built}"
    # days_failed counts every failed full-day build of the pass (fresh, promoted, waiting), not targets
    failed_full = sum(1 for b in db.builds if b[0] == "full" and not b[-1])
    assert result.days_failed == failed_full, f"{where}: days_failed {result.days_failed}"
    check_nothing_lost(db, where)  # I4
    if snap is not None:  # I1
        for d in waiting0:
            snap.full_fail.pop(d, None)
        snap.reset_trace()
        again = await run_pass(snap, settings)
        assert again.stopped == result.stopped or waiting0, where

        def prefix(x: FakeDb) -> list[tuple[Any, ...]]:
            out: list[tuple[Any, ...]] = []
            for b in x.builds:
                if b[0] == "full" and b[1] in waiting0:
                    break
                out.append(b)
            return out

        assert prefix(db) == prefix(snap), f"{where}: I1 builds {db.builds} vs {snap.builds}"
        assert db.ops == snap.ops, f"{where}: I1 claims/continuations {db.ops} vs {snap.ops}"
    return result


def always(p: Params) -> tuple[set[date], set[tuple[int | None, date]]]:
    full = {day_of(o) for o, k in p.full_fail if k is None}
    pairs = {(i, day_of(o)) for i, o, k in p.pair_fail if k is None}
    return full, pairs


def converged_b(db: FakeDb, p: Params) -> bool:
    """Everything that is not tied to an always-failing day or pair is done."""
    full, pairs = always(p)
    sys_ = p.systemic

    def fails_day(d: date) -> bool:
        return sys_ or d in full

    def fails_pair(ident: int | None, from_day: date | None, upto: date) -> bool:
        return sys_ or any(
            i == ident and y <= upto and (from_day is None or y >= from_day) for i, y in pairs
        )

    unclaimed = db.unclaimed()
    start = db.resolve_start([r.from_day for r in unclaimed])
    yesterday = db.yesterday()
    d = start
    while d <= yesterday:
        if not fails_day(d) and not db.is_complete(d):
            return False
        d += timedelta(days=1)
    if any(not fails_day(x) for x in db.dirty_days if x <= yesterday):
        return False
    for ident, x in db.dirty_pairs:
        if x > yesterday or fails_day(x):
            continue
        if not fails_pair(ident, None, x):
            return False
    for r in unclaimed:
        if r.scope == ALL_DAY:
            return False
        if not fails_pair(r.ident, r.from_day, yesterday):
            return False
    return True


def converged_c(db: FakeDb) -> bool:
    start = db.resolve_start([r.from_day for r in db.unclaimed()])
    d = start
    while d <= db.yesterday():
        if not db.is_complete(d):
            return False
        d += timedelta(days=1)
    return not db.dirty_days and not db.dirty_pairs and not db.unclaimed()


STATS = {"cases": 0, "passes": 0, "max_b": 0, "max_c": 0}


async def run_case(p: Params) -> None:
    settings = settings_of(p)
    db = build(p)
    nw = len(p.waiting)
    bound = 3 * (p.L + nw + p.idents) + 5
    for i in range(p.phase_a):
        for at, who, o in p.late:
            if at == i:
                if who == "all":
                    db.inject_all(offset_day(o))
                else:
                    db.inject_id(who if isinstance(who, int) else None, offset_day(o))
        if p.advance_every and i and i % p.advance_every == 0:
            db.advance()
        await step(db, p, settings, f"{p} pass {i}")
        STATS["passes"] += 1
    # liveness with the always-failing set fixed
    n = 0
    while not converged_b(db, p):
        assert n < bound, f"{p}: I5 not converged after {n} passes; state {db.state}"
        await step(db, p, settings, f"{p} B{n}")
        n += 1
        STATS["passes"] += 1
    STATS["max_b"] = max(STATS["max_b"], n)
    # then heal everything
    db.full_fail.clear()
    db.pair_fail.clear()
    db.all_fail = False
    n = 0
    healed = Params(**{**p.__dict__, "systemic": False, "full_fail": (), "pair_fail": ()})
    while not converged_c(db):
        assert n < bound, f"{p}: I5 healed, not converged after {n} passes; state {db.state}"
        await step(db, healed, settings, f"{p} C{n}")
        n += 1
        STATS["passes"] += 1
    STATS["max_c"] = max(STATS["max_c"], n)
    STATS["cases"] += 1


# ---- case generators ---------------------------------------------------------------------------------


def k_of(rng: random.Random) -> int | None:
    return None if rng.random() < 0.6 else rng.randint(1, 3)


def random_params(rng: random.Random) -> Params:
    L = rng.randint(6, 10)
    lookback = rng.randint(0, 3)
    max_days = rng.randint(lookback + 2, max(lookback + 2, L))
    mode = rng.choice(["first", "first", "incr", "incr", "partial"])
    have: set[int] = set()
    waiting: set[int] = set()
    if mode == "incr":
        waiting = {i for i in range(L) if rng.random() < 0.25}
    elif mode == "partial":
        have = {i for i in range(L) if rng.random() < 0.5}
        waiting = {i for i in range(L) if i not in have and rng.random() < 0.3}
    pattern = rng.choice(["random", "random", "yesterday", "adjacent", "block", "all"])
    full: dict[int, int | None] = {}
    if pattern == "random":
        pr = rng.choice([0.0, 0.15, 0.3, 0.5])
        full = {i: k_of(rng) for i in range(L) if rng.random() < pr}
    elif pattern == "yesterday":
        full = {L - 1: k_of(rng), L - 2: k_of(rng)}
    elif pattern == "adjacent":
        a = rng.randint(0, L - 2)
        full = {a: k_of(rng), a + 1: k_of(rng)}
    elif pattern == "block":
        a = rng.randint(0, L - 3)
        b = rng.randint(a + 2, L - 1)
        full = {i: None for i in range(a, b + 1)}
    elif pattern == "all":
        full = {i: None for i in range(L)}
    n_ids = rng.choice([0, 0, 1, 2, 3, 4, 5])
    pr = rng.choice([0.0, 0.0, 0.1, 0.3])
    pairs = tuple(
        (ident, o, k_of(rng))
        for ident in range(1, n_ids + 1)
        for o in range(L)
        if rng.random() < pr
    )
    id_rows: list[tuple[int | None, int | None]] = []
    same = rng.choice([None, rng.randint(0, L - 1)])
    for ident in range(1, n_ids + 1):
        for _ in range(rng.choice([1, 1, 2])):
            id_rows.append(
                (ident, same if rng.random() < 0.5 else rng.choice([None, rng.randint(0, L - 1)]))
            )
    if rng.random() < 0.3:
        id_rows.append((None, rng.choice([None, rng.randint(0, L - 1)])))
    all_rows = tuple(
        rng.choice([None, rng.randint(0, L - 1)]) for _ in range(rng.choice([0, 0, 1, 2]))
    )
    late: list[tuple[int, int | str | None, int | None]] = []
    for _ in range(rng.choice([0, 0, 1, 2])):
        who: int | str | None = "all" if rng.random() < 0.4 else rng.choice([None, 1, 2, 3])
        late.append((rng.randint(1, 3), who, rng.choice([None, rng.randint(0, L - 1)])))
    return Params(
        L=L,
        lookback=lookback,
        max_days=max_days,
        max_target_days=rng.randint(1, 6),
        crossover=rng.randint(2, 4),
        mode=mode,
        have=frozenset(have),
        waiting=frozenset(waiting),
        full_fail=tuple(sorted(full.items())),
        pair_fail=pairs,
        systemic=pattern == "all" and rng.random() < 0.7,
        all_rows=all_rows,
        id_rows=tuple(id_rows),
        advance_every=rng.choice([0, 0, 2, 3]),
        late=tuple(late),
    )


def exhaustive_params() -> list[Params]:
    """L = 6: every set of always-failing days, lookback 0..2, small and full caps, first build vs
    incremental (failing days already waiting), with an all_day row and two identity rows."""
    out = []
    for mask, lookback, big, mode in product(
        range(64), (0, 1, 2), (False, True), ("first", "incr")
    ):
        failing = tuple((i, None) for i in range(6) if mask >> i & 1)
        out.append(
            Params(
                L=6,
                lookback=lookback,
                max_days=6 if big else lookback + 2,
                max_target_days=3,
                crossover=2,
                mode=mode,
                waiting=frozenset(i for i, _ in failing) if mode == "incr" else frozenset(),
                full_fail=failing,
                all_rows=(2,),
                id_rows=((1, None), (2, 3)),
                systemic=mask == 63,
            )
        )
    return out


async def test_exhaustive_failure_sets_keep_every_invariant() -> None:
    STATS.update(cases=0, passes=0, max_b=0, max_c=0)
    cases = exhaustive_params()
    for p in cases:
        await run_case(p)
    assert STATS["cases"] == len(cases) == 768


async def test_random_scenarios_keep_every_invariant() -> None:
    STATS.update(cases=0, passes=0, max_b=0, max_c=0)
    rng = random.Random(20261219)  # noqa: S311 - a seeded sample, not a secret
    n = 3000
    for _ in range(n):
        await run_case(random_params(rng))
    assert STATS["cases"] == n
    print(f"\nsim: {STATS}")


# ---- named repros ------------------------------------------------------------------------------------


def make(p: Params) -> tuple[FakeDb, Settings]:
    return build(p), settings_of(p)


async def passes(db: FakeDb, p: Params, n: int) -> list[TableResult]:
    s = settings_of(p)
    return [await step(db, p, s, f"pass {i}") for i in range(n)]


async def test_a_perf13_always_failing_old_waiting_days_do_not_starve_newer_gaps() -> None:
    """cap - lookback old always-failing waiting days, newer never-built days: the newer days are built."""
    p = Params(
        L=12,
        lookback=1,
        max_days=5,
        max_target_days=4,
        crossover=3,
        mode="partial",
        waiting=frozenset(range(0, 4)),  # cap - lookback = 4 old waiting days
        full_fail=tuple((i, None) for i in range(4)),
    )
    db, _ = make(p)
    await passes(db, p, 1)
    assert [d for d in (day_of(i) for i in range(4, 12)) if db.is_complete(d)] == [
        day_of(i) for i in (4, 5, 6, 7, 11)
    ]  # yesterday and the oldest gaps first
    await passes(db, p, 1)
    assert all(db.is_complete(day_of(i)) for i in range(4, 12))
    assert all(db.is_waiting(day_of(i)) for i in range(4))  # still failing, still waiting


async def test_b_a_block_of_failing_fresh_days_does_not_hold_the_queue_or_the_targets() -> None:
    p = Params(
        L=60,
        lookback=0,
        max_days=100,
        max_target_days=10,
        crossover=3,
        mode="partial",
        have=frozenset(range(10)),
        full_fail=tuple((i, None) for i in range(10, 50)),  # 40 adjacent always-failing days
        all_rows=(15,),
        id_rows=((7, 2),),
    )
    db, _ = make(p)
    (res,) = await passes(db, p, 1)
    assert db.builds[0] == ("full", day_of(59), True)  # some day was built first
    assert not res.stopped
    assert all(r.processed for r in db.queue if r.scope == ALL_DAY and r.rid <= 2)
    assert (
        res.target_days_built == 8
    )  # the identity's days (the 2nd .. 9th) were rebuilt in the same pass
    assert not any(r.scope == DAY and not r.processed and r.from_day == day_of(2) for r in db.queue)
    # the failing block, and what the stop left untried, now wait
    assert all(db.is_waiting(day_of(i)) for i in range(10, 50))


async def test_p14_days_the_day_stop_left_untried_count_as_left_out() -> None:
    """A first build of 60 days, cap 100, with two adjacent always-failing days: the stop leaves the older
    days untried (waiting); the pass is capped and counts them in ``waiting_left``."""
    p = Params(
        L=60,
        lookback=0,
        max_days=100,
        max_target_days=10,
        crossover=3,
        mode="first",
        full_fail=((58, None), (57, None)),
    )
    db, _ = make(p)
    (res,) = await passes(db, p, 1)
    assert db.is_complete(day_of(59))
    assert res.capped
    assert res.waiting_left == 57  # the untried days (0..56); the two failed days are not counted
    assert all(db.is_waiting(day_of(i)) for i in range(0, 59))


async def test_c_two_failing_waiting_days_do_not_hold_back_an_identity_edit() -> None:
    p = Params(
        L=10,
        lookback=0,
        max_days=10,
        max_target_days=10,
        crossover=4,
        mode="incr",
        waiting=frozenset({3, 4}),
        full_fail=((3, None), (4, None)),
    )
    db, s = make(p)
    await step(db, p, s, "p1")
    db.inject_id(5, day_of(6))
    res = await step(db, p, s, "p2")
    assert res.target_days_built == 4
    assert not [r for r in db.unclaimed() if r.scope == DAY]


async def test_d_two_failing_adjacent_old_days_still_complete_yesterday_and_claim_the_queue() -> (
    None
):
    p = Params(
        L=8,
        lookback=0,
        max_days=10,
        max_target_days=4,
        crossover=3,
        mode="first",
        full_fail=((1, None), (2, None)),
        all_rows=(None,),
    )
    db, _ = make(p)
    await passes(db, p, 1)
    assert db.is_complete(day_of(7))  # yesterday
    assert all(r.processed for r in db.queue if r.rid == 1)  # the queue row, claimed in pass 1
    await passes(db, p, 1)
    assert not [r for r in db.unclaimed() if r.scope == ALL_DAY]
    assert {d for d in db.state if db.is_waiting(d)} == {day_of(0), day_of(1), day_of(2)}


@pytest.mark.parametrize("first_turn", range(0, 41))
async def test_e_a_recovered_waiting_day_among_forty_failing_ones_is_built_within_k_passes(
    first_turn: int,
) -> None:
    K = 40
    p = Params(
        L=50,
        lookback=0,
        max_days=100,
        max_target_days=4,
        crossover=3,
        mode="incr",
        waiting=frozenset(range(5, 46)),  # 41 waiting days
        full_fail=tuple((i, None) for i in range(5, 46) if i != 25),
    )
    db, s = make(p)
    db.turn = first_turn
    for n in range(K):
        await step(db, p, s, f"pass {n}")
        if db.is_complete(day_of(25)):
            return
    raise AssertionError(f"day 25 not built within {K} passes")


async def test_f_a_systemic_failure_costs_two_failing_builds_a_pass_and_keeps_the_complete_days() -> (
    None
):
    p = Params(
        L=9,
        lookback=2,
        max_days=6,
        max_target_days=4,
        crossover=3,
        mode="partial",
        have=frozenset({0, 1, 2, 3}),
        waiting=frozenset({4}),
        systemic=True,
        all_rows=(1,),
        id_rows=((1, 0), (2, None)),
    )
    db, s = make(p)
    before = {d: v for d, v in db.state.items() if v[0] == "complete"}
    for n in range(6):
        db.reset_trace()
        res = await step(db, p, s, f"pass {n}")
        assert res.stopped and len(db.builds) == 2 and not any(b[-1] for b in db.builds)
        assert all(db.state[d][0] == "complete" for d in before)
        assert res.target_days_built == 0 and res.targets_left == 2  # reported from the queue
        assert next(e for e in db.events if e[1] == "rollup_pass_stopped")[2]["failures"] == 2
        if n == 0:  # the first pass stopped after two day builds, and still claimed the all_day row
            assert res.targets_left == 2 and db.queue[0].processed
            assert not [b for b in db.builds if b[0] == "target"]
    assert not [r for r in db.unclaimed() if r.scope == ALL_DAY]  # claimed while stopped


async def test_g_a_target_failing_its_first_day_is_claimed_and_goes_to_the_back_of_the_line() -> (
    None
):
    p = Params(
        L=8,
        lookback=1,
        max_days=5,
        max_target_days=10,
        crossover=4,
        mode="incr",
        pair_fail=((1, 2, None),),
        id_rows=((1, 2), (2, 2)),
    )
    db, s = make(p)
    first_id = next(r.rid for r in db.queue if r.ident == 1)
    res = await step(db, p, s, "p1")
    assert len(res.failures) == 1
    conts = [op for op in db.ops if op[0] == "cont"]
    assert conts == [("cont", DAY, 1, day_of(2))]  # its failing day, not its first built day
    assert any(r.rid == first_id and r.processed for r in db.queue)
    assert db.queue[-1].ident == 1 and db.queue[-1].rid > max(
        r.rid for r in db.queue if r.ident == 2
    )
    # the other target ran in the same pass
    assert any(b[:2] == ("target", 2) and b[-1] for b in db.builds)


async def test_the_loop_state_of_a_stopped_pass_reports_targets_from_the_queue() -> None:
    p = Params(
        L=6,
        lookback=1,
        max_days=4,
        max_target_days=4,
        crossover=4,
        mode="first",
        systemic=True,
        id_rows=((1, None), (2, 3), (None, 1)),
    )
    db, s = make(p)
    res = await step(db, p, s, "p1")
    head = min(r.rid for r in db.queue if r.scope in (DAY, NOID))
    assert (res.stopped, res.targets_left, res.queue_head) == (True, 3, head)


async def test_p14_promoted_days_the_day_stop_left_untried_count_as_left_out() -> None:
    """Three identities want every day (crossover 3): the days are promoted to full builds. Two adjacent
    always-failing promoted days stop the day builds; the later promoted days are left untried (waiting)
    and the pass is capped and counts them in ``waiting_left``."""
    p = Params(
        L=14,
        lookback=0,
        max_days=14,
        max_target_days=100,
        crossover=3,
        mode="incr",
        full_fail=((1, None), (2, None)),
        id_rows=((1, 0), (2, 0), (3, 0)),
    )
    db, _ = make(p)
    (res,) = await passes(db, p, 1)
    assert res.days_stopped and not res.stopped
    assert res.crossover_days == 1  # only day 0 was built
    assert res.capped
    assert res.waiting_left == 11  # days 3..13 untried; the two failed days are not counted
    assert all(db.is_waiting(day_of(i)) for i in range(1, 14))


async def test_b15_a_day_stop_after_one_built_backlog_day_reports_it() -> None:
    """cap 4, lookback 0, D0..D9 complete, the queue re-wants D3.., D3 and D4 always fail: the pass builds
    yesterday and one older day, then two failed days stop it; the older built day is backlog progress."""
    p = Params(
        L=10,
        lookback=0,
        max_days=4,
        max_target_days=100,
        crossover=100,
        mode="incr",
        full_fail=((3, None), (4, None)),
        all_rows=(3,),
    )
    db, _ = make(p)
    (res,) = await passes(db, p, 1)
    assert res.days_stopped and not res.stopped
    assert res.backlog_built == 1


async def test_e16_1_waiting_days_built_before_a_day_stop_are_backlog_built() -> None:
    """Only waiting days are left (nothing cut: first_cut None); cap 8 tries D0..D7 in turn order: D0..D4
    build, D5 and D6 always fail and stop the day builds, D7 is untried. The five waiting days built are
    days built outside the lookback tier; the two failed days are counted in ``days_failed``."""
    p = Params(
        L=20,
        lookback=0,
        max_days=8,
        max_target_days=100,
        crossover=100,
        mode="incr",
        waiting=frozenset(range(10)),
        full_fail=((5, None), (6, None)),
    )
    db, _ = make(p)
    (res,) = await passes(db, p, 1)
    assert res.days_stopped and not res.stopped
    assert res.first_cut is None and res.capped
    assert res.backlog_built == 5 == sum(1 for b in db.builds if b[0] == "full" and b[-1])
    assert res.days_failed == 2
    assert res.waiting_left == 3  # D8, D9 (no room) and D7 (untried); D5 and D6 are days_failed


async def test_p16_1_the_same_failing_waiting_days_every_pass_leave_the_result_unchanged() -> None:
    """cap 4, lookback 0, D0..D9 complete, D1..D3 always fail and wait, an all_day row from D8 queued before
    each pass: every pass builds D9 and D8 (one day outside the lookback tier), then two waiting days fail.
    The result is the same every pass (nothing cut, one waiting day left out, two failed, backlog_built 1):
    that is what makes the loop stand still despite ``backlog_built``."""
    p = Params(
        L=10,
        lookback=0,
        max_days=4,
        max_target_days=100,
        crossover=100,
        mode="incr",
        waiting=frozenset({1, 2, 3}),
        full_fail=((1, None), (2, None), (3, None)),
    )
    db, s = make(p)
    seen = []
    for i in range(3):
        db.inject_all(day_of(8))
        res = await step(db, p, s, f"pass {i}")
        assert res.days_stopped and not res.stopped
        seen.append(
            (res.first_cut, res.gaps_left, res.waiting_left, res.days_failed, res.backlog_built)
        )
    assert seen == [(None, 0, 1, 2, 1)] * 3


async def test_e16_3_a_day_stop_inside_the_lookback_window_builds_no_backlog() -> None:
    """lookback 3, cap 5, an all_day row from D2: the pass keeps D7..D9 (the lookback tier) and D2, D3, and
    cuts D4..D6. D9 builds, D8 and D7 fail and stop the day builds (D3 and D2 untried, waiting): nothing was
    built outside the lookback tier."""
    p = Params(
        L=10,
        lookback=3,
        max_days=5,
        max_target_days=100,
        crossover=100,
        mode="incr",
        full_fail=((8, None), (7, None)),
        all_rows=(2,),
    )
    db, _ = make(p)
    (res,) = await passes(db, p, 1)
    assert res.days_stopped and not res.stopped
    assert res.first_cut == day_of(4)
    assert res.waiting_left == 2  # D3, D2 untried
    assert res.days_failed == 2
    assert res.backlog_built == 0
