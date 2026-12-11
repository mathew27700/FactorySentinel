# Decision 002: Kafka layout

**Date:** 2026-12-11
**Status:** Proposed. Written from the code on `main`; Mathew and Omar should confirm the reasons.
**Decision:** One Kafka broker in KRaft mode (Apache Kafka 4.4.0, no ZooKeeper). `sensor.raw` has
3 partitions and the message key is `machine_id`. `sensor.dlq` and `sensor.alerts` have 1
partition each.

## What the repo shows
- `docker-compose.yml`: one node that is both broker and controller
  (`KAFKA_PROCESS_ROLES: broker,controller`, a quorum of one), replication factor 1 and
  `KAFKA_NUM_PARTITIONS: 3`.
- `docs/contract.md` section 2 fixes the topics, their partitions and the key.
- On a run at 100 events a second, the 3 partitions of `sensor.raw` carried about 45%, 32% and
  21% of the events, because the machines hash unevenly onto three partitions.

## Why
- The whole stack runs on one laptop. One node is the smallest setup that still gives real
  topics, partitions and offsets.
- Kafka 4 works only in KRaft mode, so there is no separate coordination service to run.
- With `machine_id` as the key, all events of one machine go to the same partition and keep
  their order. Three partitions let Spark read in parallel and make the key matter.
- The dead-letter and alert topics carry far fewer messages than `sensor.raw` (tens to a few
  hundred in a demo run, against 100 a second), so one partition is enough.

## Consequences
- Replication factor 1 means no fault tolerance: if the broker's volume is lost, so are the
  messages. That is fine for a demo, and `make reset-live` deletes and recreates the topics
  anyway.
- The load per partition is uneven (see above); the per-partition rates from `kafka-exporter` show it.

## Alternatives
Several brokers, or a ZooKeeper-based Kafka, were not tried.
