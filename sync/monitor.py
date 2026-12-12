"""Lag report: unsent outbox rows (PLM to log), log length, and consumer offset (log to ERP)."""
from sync.db import connect


def status(conn=None):
    own = conn is None
    conn = conn or connect()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM outbox WHERE NOT sent")
        unsent = cur.fetchone()[0]
        cur.execute("SELECT coalesce(max(\"offset\"), 0) FROM log")
        head = cur.fetchone()[0]
        cur.execute("SELECT \"offset\" FROM erp_offsets WHERE consumer = 'erp'")
        pos = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM erp_applied")
        applied = cur.fetchone()[0]
    conn.rollback()
    if own:
        conn.close()
    return {"outbox_unsent": unsent, "log_head": head, "erp_offset": pos,
            "consumer_lag": head - pos, "erp_applied": applied}


if __name__ == "__main__":
    print(status())
