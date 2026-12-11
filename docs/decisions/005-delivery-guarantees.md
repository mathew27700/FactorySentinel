# Decision 005: Checkpoints plus idempotent writes

**Date:** 2026-12-11
**Status:** Proposed. Written from the code on `main`; Mathew and Omar should confirm the reasons.
**Decision:** The Spark job does not use an exactly-once sink. Spark remembers what it has read
in its checkpoints, and every Postgres write is an upsert on a natural key, so replaying a
batch does not change the tables.

## What the repo shows
`streaming/jobs/job.py`:
- `live_readings`: `ON CONFLICT (machine_id, event_time) DO UPDATE`
- `rejected_events`: `ON CONFLICT (source_partition, source_offset) DO NOTHING`
- `alerts`: `ON CONFLICT (alert_id) DO NOTHING`, where `alert_id` is an md5 of machine, rule and time
- `agg_machine_day`: `ON CONFLICT (machine_id, window_start) DO UPDATE`
- The daily window query drops readings repeated for the same machine and time before counting.
- Each of the three queries has its own checkpoint folder.

Tested (`docs/faults.md`): `docker compose kill streaming`, then start it again: 19,200 rows
and 19,200 distinct `(machine_id, event_time)`, and every finished day holds exactly 24 readings.
A `duplicate` fault leaves one row per machine and time.

## Why
Reading from Kafka with a checkpoint gives at-least-once delivery. Making the writes idempotent
is simpler than a transactional sink, and the natural keys already exist.

## Consequences
- Postgres is safe against replays. The Kafka topics `sensor.dlq` and `sensor.alerts` are
  written with `df.write.format("kafka")` inside each batch and are not deduplicated, so a batch
  replayed after a crash could publish its messages twice. A consumer should use `alert_id`.
  We did not test a crash in the middle of a batch.
- The Parquet lake is an append-only file sink, so a reading sent twice stays twice in the lake.
  Nothing reads the lake yet, so this has no effect today.
