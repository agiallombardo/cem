"""Runs the SQL and Python in references/server.md literally (SQLite), including a lease takeover with a paused owner."""
import re
import sqlite3
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

sys.dont_write_bytecode = True
DOC = (Path(__file__).resolve().parents[2] / "references" / "server.md").read_text()
SQL = {}
for block in re.findall(r"```sql\n(.*?)```", DOC, re.S):
    parts = re.split(r"^-- (\w+)[^\n]*\n", block, flags=re.M)
    for name, body in zip(parts[1::2], parts[2::2]):
        SQL[name] = body.strip()
P = {"t": "ten", "p": "", "op": "orders.pay:42", "k": "key-1", "hash": "h1", "lease": 30, "retention": 1000, "now": 100}


def db():
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(SQL["schema"])
    return conn


def run(conn, name, **kw):
    return conn.execute(SQL[name], {**P, **kw}).rowcount


def row(conn, **kw):
    return conn.execute(SQL["read"], {**P, **kw}).fetchone()


def test_sql_blocks_are_all_present():
    assert set(SQL) == {"schema", "open", "claim", "read", "takeover", "finish", "forget", "resolve", "keyset_index", "keyset", "keyset_low"}


def test_paused_owner_cannot_overwrite_or_delete_after_takeover():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1  # A owns it until 130, then pauses
    assert run(c, "claim", me="B", now=110) == 0  # a retry within the lease only reads
    r = row(c)
    assert r["state"] == "in_progress" and r["owner"] == "A" and r["lease_until"] == 130
    assert run(c, "takeover", me="B", now=110) == 0  # not past the lease: no takeover
    assert run(c, "takeover", me="B", now=200) == 1  # past it: B owns the key
    assert run(c, "takeover", me="C", now=200) == 0  # a racing third retry loses
    assert row(c)["owner"] == "B" and row(c)["state"] == "in_progress"
    # the original wakes up: both its result write and its connect-failure delete are fenced out
    assert run(c, "finish", me="A", s=201, h="{}", b="A's late result") == 0
    assert run(c, "forget", me="A") == 0
    assert row(c)["state"] == "in_progress" and row(c)["owner"] == "B"
    assert run(c, "finish", me="B", s=201, h="{}", b="B's result") == 1  # the new owner's fenced write matches
    final = row(c)
    assert (final["state"], final["body"], final["owner"]) == ("done", "B's result", "B")
    assert run(c, "finish", me="A", s=1, h="{}", b="x") == 0 and row(c)["body"] == "B's result"  # still no overwrite
    assert run(c, "takeover", me="C", now=10**6) == 0  # a done row is never taken over


def test_unknown_row_is_recovered_by_takeover_and_then_finished():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1
    assert c.execute("UPDATE idempotency SET state='unknown' WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k "
                     "AND owner=:me AND state='in_progress'", {**P, "me": "A"}).rowcount == 1  # step 3: a timeout
    assert run(c, "takeover", me="B", now=110) == 0  # still within the lease: 409
    assert run(c, "takeover", me="B", now=500) == 1
    assert row(c)["state"] == "in_progress"  # takeover moved it back, so B's fenced write can match
    assert run(c, "finish", me="B", s=200, h="{}", b="recovered") == 1
    assert row(c)["state"] == "done" and row(c)["body"] == "recovered"
    assert run(c, "finish", me="A", s=200, h="{}", b="stale") == 0


def test_forget_deletes_only_the_owners_in_progress_row_and_parked_is_never_taken_over():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1
    assert run(c, "forget", me="B") == 0 and row(c) is not None
    assert run(c, "forget", me="A") == 1 and row(c) is None  # connect failure: nothing was sent
    assert run(c, "claim", me="A", now=100) == 1
    assert c.execute("UPDATE idempotency SET state='parked' WHERE owner='A' AND state='in_progress'").rowcount == 1
    assert run(c, "takeover", me="B", now=10**6) == 0 and run(c, "finish", me="A", s=1, h="{}", b="x") == 0
    assert row(c)["state"] == "parked"
    purge = "DELETE FROM idempotency WHERE state IN ('done', 'failed') AND expires_at < :now"
    assert c.execute(purge, {"now": 10**9}).rowcount == 0 and row(c) is not None  # unresolved rows are never purged


def settle(c, state, me):  # step 3, with another SET
    return c.execute("UPDATE idempotency SET state=:st WHERE tenant_id=:t AND principal=:p AND operation=:op AND key=:k AND owner=:me AND state='in_progress'",
                     {**P, "st": state, "me": me}).rowcount


def test_forget_is_for_the_first_executor_only():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1 and row(c)["attempts"] == 1
    assert settle(c, "unknown", "A") == 1  # the send timed out: the outcome is unknown
    assert run(c, "takeover", me="B", now=500) == 1 and row(c)["attempts"] == 2
    assert run(c, "forget", me="B") == 0  # B's connect failure must not delete: A's send may have gone through
    assert row(c)["owner"] == "B" and row(c)["state"] == "in_progress"
    assert settle(c, "unknown", "B") == 1  # so after a takeover that outcome is `unknown`
    assert run(c, "claim", me="C", now=501, hash="different") == 0  # the intent survives: a different body still reads 422
    assert row(c)["request_hash"] == "h1"


def test_a_provider_429_after_a_takeover_sets_unknown_because_forget_matches_nothing():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1 and run(c, "takeover", me="B", now=500) == 1  # A's send may have gone through
    assert run(c, "forget", me="B") == 0  # B gets our own 429: step 3 deletes only at attempts=1
    assert row(c)["owner"] == "B" and row(c)["state"] == "in_progress"  # rowcount 0 and still mine: step 3 sets `unknown`, it does not touch nothing
    assert settle(c, "unknown", "B") == 1 and row(c)["state"] == "unknown"
    assert run(c, "claim", me="C", now=501, hash="different") == 0 and row(c)["request_hash"] == "h1"  # the intent survives
    assert "Delete only if attempts=1 and every attempt of this executor ended in a definite non-execution (connect failure, or a 401/429 refusal); if any attempt could have executed (timeout, 5xx, unreadable 2xx, crash) set `unknown`; an internal retry after a could-have-executed attempt counts as that attempt; otherwise, unless the last outcome is `done` or `failed`, set `unknown`." in DOC
    assert "Rowcount 0 from `forget`: re-read the owner; still mine: `unknown`; else as for any other rowcount 0." in DOC


def test_a_single_429_deletes_but_a_timeout_then_429_keeps_the_intent():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1
    assert run(c, "forget", me="A") == 1 and row(c) is None  # attempts=1, the only attempt was refused: nothing was executed
    assert run(c, "claim", me="A", now=100) == 1
    assert settle(c, "unknown", "A") == 1  # a timeout may have executed: the executor sets `unknown`, so a later 429 cannot delete
    assert run(c, "forget", me="A") == 0 and row(c)["state"] == "unknown"
    assert "nothing was executed\nDELETE" in DOC and "Purge in bounded batches" in DOC


def test_done_and_resolve_restart_retention():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1 and row(c)["state"] == "in_progress"
    assert c.execute("SELECT expires_at FROM idempotency").fetchone()[0] == 1100
    assert run(c, "takeover", me="B", now=5000) == 1
    assert run(c, "finish", me="B", now=5000, s=200, h="{}", b="late") == 1
    assert c.execute("SELECT expires_at FROM idempotency").fetchone()[0] == 6000  # not purgeable the moment it settles
    purge = "DELETE FROM idempotency WHERE state IN ('done', 'failed') AND expires_at < :now"
    assert c.execute(purge, {"now": 5001}).rowcount == 0
    assert run(c, "claim", me="A", now=100, k="p") == 1
    c.execute("UPDATE idempotency SET state='parked' WHERE key='p'")
    assert run(c, "resolve", k="p", now=9000, s2="failed", s=402, h="{}", b="declined") == 1
    assert c.execute("SELECT state, expires_at FROM idempotency WHERE key='p'").fetchone()[:] == ("failed", 10000)
    assert run(c, "resolve", k=P["k"], now=9000, s2="failed", s=1, h="{}", b="x") == 0  # only a parked row can be resolved


def respond(r, req_hash):  # step 1's table, applied after a read or after a fenced-out write
    if r is None:
        return "claim again"
    if r["request_hash"] != req_hash:
        return 422
    return ("replay", r["status"]) if r["state"] in ("done", "failed") else 409


def test_no_row_means_claim_again_and_a_fenced_out_write_applies_the_state_table():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1 and run(c, "claim", me="B", now=101) == 0
    c.execute("DELETE FROM idempotency")  # A forgot the row between B's claim and read
    assert respond(row(c), "h1") == "claim again" and run(c, "claim", me="B", now=102) == 1  # the bounded retry wins
    assert run(c, "takeover", me="C", now=500) == 1
    assert run(c, "finish", me="B", s=200, h="{}", b="x") == 0  # B was fenced out: re-read, do not replay a NULL status
    r = row(c)
    assert r["status"] is None and respond(r, "h1") == 409 and respond(r, "other") == 422
    assert run(c, "finish", me="C", now=501, s=201, h="{}", b="y") == 1 and respond(row(c), "h1") == ("replay", 201)


def plan(c, sql, **kw):
    return " ".join(r[3] for r in c.execute("EXPLAIN QUERY PLAN " + sql, {**P, **kw}))


RECOVERY = " AND state IN ('in_progress', 'unknown') AND lease_until < :now"


def test_open_rows_index_serves_alerts_and_recovery_which_drives_takeover_for_a_principal():
    c = db()
    for state in ("in_progress", "unknown", "parked"):
        run(c, "claim", me="A", now=100, k=state, p="user-7")
        c.execute("UPDATE idempotency SET state=? WHERE key=?", (state, state))
    assert "idem_open" in plan(c, SQL["open"])
    assert len(c.execute(SQL["open"]).fetchall()) == 3
    recovery = c.execute(SQL["open"].rstrip(";") + RECOVERY, {"now": 500}).fetchall()
    assert sorted(r["state"] for r in recovery) == ["in_progress", "unknown"]  # parked rows wait for a human
    assert all(r["principal"] == "user-7" for r in recovery)
    for r in recovery:  # the open row alone carries everything takeover needs
        assert run(c, "takeover", me="B", now=500, t=r["tenant_id"], p=r["principal"], op=r["operation"], k=r["key"]) == 1
    assert "idem_expiry" in plan(c, "SELECT key FROM idempotency WHERE state IN ('done', 'failed') AND expires_at < :now", now=1)


def test_a_fenced_out_executor_with_no_row_is_409_not_a_new_claim():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1 and run(c, "takeover", me="B", now=500) == 1
    c.execute("DELETE FROM idempotency")  # purged or forgotten between B's takeover and A's late write
    assert run(c, "finish", me="A", s=200, h="{}", b="x") == 0 and row(c) is None  # A is fenced out and finds no row: 409, A never re-claims


def test_keyset_with_mixed_directions_seeks_on_the_sort_column():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE items (tenant_id TEXT NOT NULL, id INT NOT NULL, sort INT NOT NULL, PRIMARY KEY (tenant_id, id))")
    c.executescript(SQL["keyset_index"])
    rows = [("t", i, i // 7) for i in range(1, 600)] + [("other", i + 1000, 1) for i in range(50)]
    c.executemany("INSERT INTO items VALUES (?, ?, ?)", rows)
    c.execute("ANALYZE")
    walked, after = [], {"s": -1, "id": 10**9}
    while True:
        page = [r[0] for r in c.execute(SQL["keyset"].replace("LIMIT 50", "LIMIT 20"), {"t": "t", **after})]
        if not page:
            break
        walked += page
        last = next(r for r in rows if r[1] == page[-1])
        after = {"s": last[2], "id": last[1]}
    assert walked == [r[1] for r in sorted((r for r in rows if r[0] == "t"), key=lambda r: (r[2], -r[1]))]  # every row once, mixed order
    assert "sort>?" in plan(c, SQL["keyset"], s=3, id=5, t="t")  # the range bound reaches the index, not only tenant_id


def test_begin_immediate_needs_the_default_connection_mode(tmp_path):
    if sys.version_info < (3, 12):
        return
    conn = sqlite3.connect(str(tmp_path / "m.db"), autocommit=False)  # a transaction is already open
    try:
        conn.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError:
        return
    raise AssertionError("expected OperationalError")


def test_request_hash_is_compared_before_the_lease_state():
    c = db()
    assert run(c, "claim", me="A", now=100) == 1
    assert run(c, "claim", me="B", now=110, hash="h2") == 0
    r = row(c)
    assert r["request_hash"] != "h2"  # the caller answers 422 here, never 409, even while A is still in flight


def test_python_block_runs_with_eight_threads(tmp_path):
    code = re.search(r"```python\n(# conn: sqlite3.*?)```", DOC, re.S).group(1)
    path = str(tmp_path / "idem.db")
    setup = sqlite3.connect(path)
    setup.executescript(SQL["schema"] + "CREATE TABLE payments (id INTEGER PRIMARY KEY, tenant_id TEXT);")
    setup.commit()
    seen = []

    got = []

    def do_effect(conn, tenant, principal, body):
        got.append((tenant, principal))
        conn.execute("INSERT INTO payments (tenant_id) VALUES (?)", (tenant,))
        if body == "boom":
            raise RuntimeError("409")
        return SimpleNamespace(status=201, headers_json="{}", body="created", kind="new")

    ns = {"error": lambda status, code: (status, code), "replay": lambda r: ("replay", r["body"]),
          "visible": lambda conn, tenant, principal, r: tenant == "ten", "do_effect": do_effect}
    exec(code, ns)  # noqa: S102 - the documented snippet, run as written

    def call(key="k", h="h1", tenant="ten", body="ok"):
        conn = sqlite3.connect(path, timeout=20)
        conn.row_factory = sqlite3.Row
        try:
            return ns["create_payment"](conn, tenant, "", key, h, body)
        finally:
            conn.close()
    threads = [threading.Thread(target=lambda: seen.append(call())) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    count = lambda: sqlite3.connect(path).execute("SELECT count(*) FROM payments").fetchone()[0]  # noqa: E731
    assert count() == 1 and sum(1 for r in seen if getattr(r, "kind", "") == "new") == 1 and seen.count(("replay", "created")) == 7
    assert call(h="other") == (422, "idempotency_key_reused")
    ns["visible"] = lambda conn, tenant, principal, r: False  # a stored resource the caller may not see is a 404, not a replay
    assert call() == (404, "not_found")
    ns["visible"] = lambda conn, tenant, principal, r: True
    # a failed effect rolls the claim back with it: a retry can run again
    try:
        call(key="k2", body="boom")
    except RuntimeError:
        pass
    assert sqlite3.connect(path).execute("SELECT count(*) FROM idempotency WHERE key='k2'").fetchone()[0] == 0 and count() == 1
    # another principal's row, same key: a different slot
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    assert ns["create_payment"](conn, "ten", "user-2", "k", "h1", "ok").kind == "new" and count() == 2
    assert got[-1] == ("ten", "user-2") and ("ten", "") in got  # do_effect gets tenant and principal


def test_low_cardinality_sort_two_seek_form_walks_every_row_once():
    c = sqlite3.connect(":memory:")
    c.execute("CREATE TABLE items (tenant_id TEXT NOT NULL, id INT NOT NULL, sort INT NOT NULL, PRIMARY KEY (tenant_id, id))")
    c.executescript(SQL["keyset_index"])
    rows = [("t", i, i % 3) for i in range(1, 200)] + [("other", i + 1000, 1) for i in range(20)]
    c.executemany("INSERT INTO items VALUES (?, ?, ?)", rows)
    walked, after = [], {"s": -1, "id": 10**9}
    while True:
        page = c.execute(SQL["keyset_low"].replace("LIMIT 50", "LIMIT 20"), {"t": "t", **after}).fetchall()
        if not page:
            break
        walked += [r[0] for r in page]
        after = {"s": page[-1][1], "id": page[-1][0]}
    assert walked == [r[1] for r in sorted((r for r in rows if r[0] == "t"), key=lambda r: (r[2], -r[1]))]
    seeks = plan(c, SQL["keyset_low"], t="t", s=1, id=5)
    assert "sort=? AND id<?" in seeks and "sort>?" in seeks  # both seeks use the index, not a scan of the tie group
    assert " AS a" in SQL["keyset_low"] and " AS b" in SQL["keyset_low"]  # MySQL and Postgres 15 need derived-table aliases
