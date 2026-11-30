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
P = {"t": "ten", "p": "", "op": "orders.pay:42", "k": "key-1", "hash": "h1", "lease": 30, "retention": 1000}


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
    assert set(SQL) == {"schema", "claim", "read", "takeover", "finish", "forget"}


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

    def do_effect(conn, tenant, body):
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
