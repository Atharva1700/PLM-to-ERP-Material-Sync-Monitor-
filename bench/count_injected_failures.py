"""Counts injected ERP failures during a full drain of 10,000 events at FAIL_RATE (argv, default 0.03), no process kills."""
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
RATE = float(sys.argv[1]) if len(sys.argv) > 1 else 0.03
os.environ["FAIL_RATE"] = str(RATE)
import subprocess  # noqa: E402
subprocess.run(["psql", "-h", "localhost", "-U", "claude", "-d", "syncdb", "-q", "-f", "schema.sql"],
               cwd=ROOT, env=dict(os.environ, PGPASSWORD="claude"), check=True, stderr=subprocess.DEVNULL)
from sync import consumer, plm, relay, monitor  # noqa: E402
from sync.db import connect  # noqa: E402

consumer.FAIL_RATE = RATE
plm.produce(10_000)
conn = connect()
while relay.run_once(conn):
    pass
failures, batches = 0, 0
while True:
    try:
        n = consumer.run_once(conn)
        batches += 1
        if n == 0:
            break
    except RuntimeError:
        conn.rollback()
        failures += 1
out = {"fail_rate": RATE, "injected_failures": failures, "successful_batches": batches, **monitor.status()}
(ROOT / "results" / "fault_injection.json").write_text(json.dumps(out, indent=2))
print(json.dumps(out, indent=2))
