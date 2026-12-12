"""PLM side: a BOM edge change updates plm_bom and inserts the outbox event in ONE transaction,
so a change is never saved without its event (or the other way round)."""
import json
import random
import uuid

from sync.db import connect


def make_change(rng, n_parts):
    parent = rng.randint(1, n_parts)
    child = rng.randint(n_parts + 1, n_parts * 2)
    return parent, child, rng.randint(1, 12)


def apply_change(conn, parent, child, qty):
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO plm_bom (parent_id, child_id, qty, version) VALUES (%s, %s, %s, 1)
               ON CONFLICT (parent_id, child_id)
               DO UPDATE SET qty = EXCLUDED.qty, version = plm_bom.version + 1
               RETURNING version""",
            (parent, child, qty),
        )
        version = cur.fetchone()[0]
        event = {"parent_id": parent, "child_id": child, "qty": qty, "version": version}
        cur.execute("INSERT INTO outbox (event_id, payload) VALUES (%s, %s)",
                    (str(uuid.uuid4()), json.dumps(event)))
    return version


def produce(n, seed=11, n_parts=2000, batch=200):
    rng = random.Random(seed)
    conn = connect()
    try:
        for i in range(n):
            apply_change(conn, *make_change(rng, n_parts))
            if (i + 1) % batch == 0:
                conn.commit()
        conn.commit()
    finally:
        conn.close()
