"""Chaos run: 10,000 PLM BOM changes are produced while the relay and ERP consumer are SIGKILLed at random
moments and restarted. The consumer also has 3% injected ERP write failures. Afterwards the run drains
and checks: every event reached the log once, was applied once at the ERP, and the ERP BOM equals the PLM BOM."""
import json
import os
import random
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from sync import monitor, plm  # noqa: E402
from sync.db import connect  # noqa: E402

N_EVENTS = 10_000
KILL_WINDOW_S = 25.0
ENV = dict(os.environ, FAIL_RATE="0.03", PYTHONPATH=str(ROOT))


def start(mod):
    return subprocess.Popen([sys.executable, "-m", mod], cwd=ROOT, env=ENV,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def reset():
    subprocess.run(["psql", "-h", "localhost", "-U", "claude", "-d", "syncdb", "-q", "-f", "schema.sql"],
                   cwd=ROOT, env=dict(os.environ, PGPASSWORD="claude"), check=True, stderr=subprocess.DEVNULL)


def verify():
    conn = connect()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM outbox")
        outbox = cur.fetchone()[0]
        cur.execute("SELECT count(*), count(DISTINCT event_id) FROM log")
        log_rows, log_distinct = cur.fetchone()
        cur.execute("SELECT count(*) FROM erp_applied")
        applied = cur.fetchone()[0]
        cur.execute("""SELECT count(*) FROM erp_applied a WHERE NOT EXISTS
                       (SELECT 1 FROM outbox o WHERE o.event_id = a.event_id)""")
        stray = cur.fetchone()[0]
        cur.execute("""SELECT count(*) FROM plm_bom p FULL OUTER JOIN erp_bom e
                       ON p.parent_id = e.parent_id AND p.child_id = e.child_id
                       WHERE p.qty IS DISTINCT FROM e.qty OR p.version IS DISTINCT FROM e.version""")
        mismatched_edges = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM plm_bom")
        plm_edges = cur.fetchone()[0]
    conn.close()
    return {
        "events_produced": outbox,
        "log_rows": log_rows,
        "log_distinct_events": log_distinct,
        "erp_applied_events": applied,
        "erp_applied_not_from_outbox": stray,
        "plm_edges": plm_edges,
        "edges_mismatched_plm_vs_erp": mismatched_edges,
    }


def main():
    reset()
    procs = {"relay": start("sync.relay"), "consumer": start("sync.consumer")}
    kills = {"relay": 0, "consumer": 0}
    producer = threading.Thread(target=plm.produce, args=(N_EVENTS,))
    t0 = time.time()
    producer.start()
    rng = random.Random(5)
    while producer.is_alive() or time.time() - t0 < KILL_WINDOW_S:
        time.sleep(rng.uniform(0.15, 0.6))
        name = rng.choice(["relay", "consumer"])
        procs[name].send_signal(signal.SIGKILL)
        procs[name].wait()
        kills[name] += 1
        procs[name] = start(f"sync.{name}")
    producer.join()
    deadline = time.time() + 180
    while time.time() < deadline:
        s = monitor.status()
        if s["outbox_unsent"] == 0 and s["consumer_lag"] == 0 and s["erp_applied"] == N_EVENTS:
            break
        for name, p in procs.items():
            if p.poll() is not None:
                procs[name] = start(f"sync.{name}")
        time.sleep(0.5)
    for p in procs.values():
        p.terminate()
        p.wait()
    result = {"kills": kills, "drained": monitor.status(), "elapsed_s": round(time.time() - t0, 1),
              **verify()}
    result["zero_loss"] = (result["events_produced"] == N_EVENTS
                           and result["erp_applied_events"] == N_EVENTS
                           and result["log_distinct_events"] == N_EVENTS
                           and result["edges_mismatched_plm_vs_erp"] == 0
                           and result["erp_applied_not_from_outbox"] == 0)
    out = ROOT / "results" / "chaos.json"
    out.write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
