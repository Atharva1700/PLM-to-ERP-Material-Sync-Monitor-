"""Fixed cases: duplicate delivery applied once, a stale version never overwrites a newer one,
a relay rerun after a crash adds no duplicate log rows, and a rolled-back batch leaves no trace."""
import json
import sys
import uuid
from pathlib import Path

from psycopg2.extras import Json

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sync import consumer, relay  # noqa: E402
from sync.db import connect  # noqa: E402


def fresh():
    import subprocess, os
    subprocess.run(["psql", "-h", "localhost", "-U", "claude", "-d", "syncdb", "-q", "-f", "schema.sql"],
                   cwd=ROOT, env=dict(os.environ, PGPASSWORD="claude"), check=True, stderr=subprocess.DEVNULL)
    return connect()


def add_outbox(conn, parent, child, qty, version, eid=None):
    eid = eid or str(uuid.uuid4())
    with conn.cursor() as cur:
        cur.execute("INSERT INTO outbox (event_id, payload) VALUES (%s, %s)",
                    (eid, Json({"parent_id": parent, "child_id": child, "qty": qty, "version": version})))
    conn.commit()
    return eid


def test_duplicate_delivery_applied_once():
    conn = fresh()
    eid = add_outbox(conn, 1, 2, 5, 1)
    relay.run_once(conn)
    with conn.cursor() as cur:  # the same event arrives again (e.g. after a crash before the offset commit)
        cur.execute("INSERT INTO log (event_id, payload) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                    (eid, Json({"parent_id": 1, "child_id": 2, "qty": 5, "version": 1})))
    conn.commit()
    consumer.run_once(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM erp_applied")
        assert cur.fetchone()[0] == 1


def test_stale_version_does_not_overwrite():
    conn = fresh()
    add_outbox(conn, 1, 2, 9, 2)
    add_outbox(conn, 1, 2, 4, 1)  # older version arrives later
    relay.run_once(conn)
    consumer.run_once(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT qty, version FROM erp_bom WHERE parent_id = 1 AND child_id = 2")
        assert cur.fetchone() == (9, 2)


def test_relay_rerun_adds_no_duplicate_log_rows():
    conn = fresh()
    eid = add_outbox(conn, 3, 4, 1, 1)
    with conn.cursor() as cur:  # simulate a crash after the log insert but before marking sent
        cur.execute("INSERT INTO log (event_id, payload) VALUES (%s, %s)",
                    (eid, Json({"parent_id": 3, "child_id": 4, "qty": 1, "version": 1})))
    conn.commit()
    relay.run_once(conn)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM log WHERE event_id = %s", (eid,))
        assert cur.fetchone()[0] == 1


def test_rolled_back_batch_leaves_no_trace(monkeypatch):
    conn = fresh()
    add_outbox(conn, 5, 6, 2, 1)
    relay.run_once(conn)
    monkeypatch.setattr(consumer, "FAIL_RATE", 1.0)
    try:
        consumer.run_once(conn)
    except RuntimeError:
        conn.rollback()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM erp_applied")
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT \"offset\" FROM erp_offsets")
        assert cur.fetchone()[0] == 0


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn() if "monkeypatch" not in fn.__code__.co_varnames else print("skip", name)
            print("ok", name)
