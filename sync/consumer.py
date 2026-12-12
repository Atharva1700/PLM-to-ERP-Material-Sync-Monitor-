"""ERP consumer. One transaction per batch: apply the edges, record each event id, and advance the
offset. A crash or injected failure rolls the whole batch back, so the offset and the effects always agree.
FAIL_RATE (env, default 0) injects ERP write failures to simulate an ERP outage."""
import os
import random
import sys
import time

from sync.db import connect

FAIL_RATE = float(os.environ.get("FAIL_RATE", "0"))
rng = random.Random()


def run_once(conn, batch=200):
    with conn.cursor() as cur:
        cur.execute("SELECT \"offset\" FROM erp_offsets WHERE consumer = 'erp' FOR UPDATE")
        pos = cur.fetchone()[0]
        cur.execute("SELECT \"offset\", event_id, payload FROM log WHERE \"offset\" > %s ORDER BY \"offset\" LIMIT %s",
                    (pos, batch))
        rows = cur.fetchall()
        if not rows:
            conn.rollback()
            return 0
        applied_new = 0
        for off, event_id, payload in rows:
            cur.execute("INSERT INTO erp_applied (event_id) VALUES (%s) ON CONFLICT DO NOTHING RETURNING 1",
                        (event_id,))
            if cur.fetchone() is None:
                continue  # already applied in an earlier, committed batch
            e = payload
            cur.execute(
                """INSERT INTO erp_bom (parent_id, child_id, qty, version) VALUES (%s, %s, %s, %s)
                   ON CONFLICT (parent_id, child_id)
                   DO UPDATE SET qty = EXCLUDED.qty, version = EXCLUDED.version
                   WHERE erp_bom.version < EXCLUDED.version""",
                (e["parent_id"], e["child_id"], e["qty"], e["version"]),
            )
            applied_new += 1
        if FAIL_RATE and rng.random() < FAIL_RATE:
            raise RuntimeError("injected ERP write failure")
        cur.execute("UPDATE erp_offsets SET \"offset\" = %s WHERE consumer = 'erp'", (rows[-1][0],))
    conn.commit()
    return len(rows)


def main():
    conn = connect()
    while True:
        try:
            n = run_once(conn)
        except RuntimeError as exc:
            conn.rollback()
            print("retry:", exc, flush=True)
            time.sleep(0.1)
            continue
        time.sleep(0.05 if n == 0 else 0)


if __name__ == "__main__":
    sys.exit(main())
