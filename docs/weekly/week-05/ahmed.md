# Week 5 · Ahmed (Processing)

Sun 29 Nov to Sat 5 Dec 2026, plus the work after the deadline up to 11 December. Written on 11
December.

## Done this week
- **Verified the Spark job on clean runs** (PR #25, closes #9 and #10). Added
  `tests/integration/verify_stream.py`, which sends a fixed set of events, and
  `docs/verification.md`. With synthetic events: all 8 invalid messages reached
  `rejected_events` and `sensor.dlq` with the right reason; resent readings added no rows; 4
  per-reading alerts and 1 day alert fired as expected; the lake held every valid event; after
  `docker compose kill streaming` and a restart nothing was lost or doubled. With the real
  simulator and five faults at once: 12,082 rows = 12,082 distinct keys, and `make quality`
  failed exactly on the malformed and late faults.
- **Pipeline dashboard in Grafana** (PR #27, issue #26): Kafka traffic per topic, rejected share,
  alerts per minute and events per partition, from Prometheus and kafka-exporter.
- **Spark streaming metrics** (PR #29, issue #28): the job exposes its metrics to Prometheus
  (`PrometheusServlet` on port 4040), the three queries got stable names (`main`, `windows`,
  `lake`), and 9 new panels show input rate, processing rate, batch latency, watermark and
  window state per query.
- **README and architecture** (PR #30, part of #14): a quick start that matches the real order of
  commands, a Usage section, and two fixes: Airflow does not read the Parquet lake, and
  kafka-exporter cannot show consumer lag for Spark.

## Pull requests merged
- None yet. #25, #27, #29 and #30 were opened on 4 December with green CI and are waiting for
  a review. #29 is stacked on #27.

## Not done, and why
- `docs/processing.md`, `docs/demo-run-sheet.md`, and the full stack dry run slipped past Saturday 5 December while finishing verification (#25) and Spark metrics (#27, #29); all three were completed by 11 December.
- Optional stretch (Azure Databricks with Event Hubs): not done.

## After the deadline (6 to 11 December)
- PR #31 (closes #14): decisions 002 to 006, `docs/demo-run-sheet.md` with a timed 12-minute
  demo script and likely questions, and screenshots from a real run on 11 December.
- `docs/processing.md` and `docs/validation-rules.md`.
- This report and the reports for weeks 1 to 4.

## Blockers / help I need
- Reviews and merges, in this order: #25; #27 then #29; #30 then #31. They touch `docs/`,
  `monitoring/` and `docker-compose.yml`, so Mathew needs to look at them.

## Plan for next week
- Get the open PRs merged, add the pipeline screenshots to the docs, rehearse my part of the demo.

## What I learned
- Spark's Kafka source keeps its read position in the checkpoint, not in a Kafka consumer group,
  so Kafka tools cannot show its lag; Spark's own metrics have to.
- A watermark with append mode writes each day once, finished; together with upserts on natural
  keys this makes a restart safe.

## Hours spent (rough)
- ~16 hours
