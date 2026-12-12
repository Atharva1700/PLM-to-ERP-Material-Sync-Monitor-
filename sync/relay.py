"""Outbox relay: copies unsent outbox rows to the log and marks them sent, in one transaction.
If it crashes between the two steps, the rerun re-inserts into the log; ON CONFLICT on event_id
makes that a no-op, so the log never holds a duplicate event."""
import sys
import time

from psycopg2.extras import Json

from sync.db import connect


def run_once(conn, batch=200):
    with conn.cursor() as cur:
        cur.execute("SELECT id, event_id, payload FROM outbox WHERE NOT sent ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED",
                    (batch,))
        rows = cur.fetchall()
        if not rows:
            conn.rollback()
            return 0
        for _, event_id, payload in rows:
            cur.execute("INSERT INTO log (event_id, payload) VALUES (%s, %s) ON CONFLICT (event_id) DO NOTHING",
                        (event_id, Json(payload)))
        cur.execute("UPDATE outbox SET sent = true WHERE id = ANY(%s)", ([r[0] for r in rows],))
    conn.commit()
    return len(rows)


def main():
    conn = connect()
    idle = 0.05
    while True:
        n = run_once(conn)
        time.sleep(idle if n == 0 else 0)


if __name__ == "__main__":
    sys.exit(main())
