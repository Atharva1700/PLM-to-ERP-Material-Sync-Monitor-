# PLM-to-ERP Material Sync Monitor

Keeps an ERP's BOM edges in step with PLM changes through an outbox, a relay, and an idempotent consumer,
and checks that nothing is lost when processes die or the ERP side rejects writes.

## Pipeline
1. `sync/plm.py`: a BOM edge change updates `plm_bom` and inserts an `outbox` row in one transaction.
2. `sync/relay.py`: copies unsent outbox rows into `log` (the replay stream) and marks them sent, in one transaction. `ON CONFLICT (event_id)` makes reruns safe.
3. `sync/consumer.py`: applies a batch of `log` rows to `erp_bom` and records each event id in `erp_applied`. The offset moves in the same transaction, so a rollback leaves offset and effects in agreement. Stale versions never overwrite newer ones.
4. `sync/monitor.py`: lag report (unsent outbox, log head, consumer offset).

## Run
- PostgreSQL database `syncdb` (default DSN `postgresql://claude:claude@localhost:5432/syncdb`, override with `SYNC_DSN`).
- `psql -f schema.sql`, then `python -m sync.relay` and `python -m sync.consumer` in separate terminals.
- `python -m sync.monitor` for lag.
- `pytest tests/` for unit checks. `python bench/chaos.py` for the chaos run. `python bench/count_injected_failures.py 0.25` for the rollback run.

## Results
- **Chaos run** (`results/chaos.json`): 10,000 BOM changes produced while the relay was SIGKILLed 35 times and the consumer 28 times, at random moments, with restarts. The consumer also had a 3% injected write failure rate. After draining: 10,000 events in the outbox, 10,000 distinct events in the log, 10,000 events applied at the ERP, zero ERP events that did not come from the outbox, and zero edges differing between PLM and ERP. The whole run took 25 s.
- **Rollback run** (`results/fault_injection.json`): 25% injected failures over a full drain. 16 batches rolled back and retried, and the final state still has all 10,000 events applied and zero lag.
- A 3% run with no kills (not saved) had 0 injected failures in 51 batches, which is plausible at that rate and says nothing about the rollback path. The 25% run is what exercises it.
- Unit tests (4): duplicate delivery applied once, stale version never overwrites, relay rerun adds no duplicate log rows, rolled-back batch leaves no trace.

Log offsets have gaps. Rolled-back inserts consume sequence values, so `log_head` ends at 10,212 for 10,000 events in the chaos run. The consumer reads by `offset > position`, so gaps do not matter.

## Not done or substituted
- **Kafka was not used.** No broker was reachable, and the download host was blocked. The `log` table is a stand-in with the same role: append-only, offset per record, consumer position committed with the apply. It has none of Kafka's partitioning, replication, or consumer-group behaviour.
- **Docker was not used.** The Dockerfile is written but was never built or run.
- "Outages" here are process SIGKILLs and injected ERP write failures. Postgres itself was not taken down, and there was no network partition.
- The consumer is single-threaded; there is no multi-partition ordering to test.
