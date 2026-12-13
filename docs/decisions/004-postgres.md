# Decision 004: One Postgres server for live data and the warehouse

**Date:** 2026-12-11
**Status:** Proposed. Written from the code on `main`; Mathew and Omar should confirm the reasons.
**Decision:** A single PostgreSQL 18 server holds the live tables (`live_readings`,
`agg_machine_day`, `alerts`, `rejected_events`), the warehouse (`dim_*`, `fact_*`, the views and
`dq_results`) and, in a separate database named `airflow`, Airflow's own metadata.

## What the repo shows
- `docker-compose.yml` has one `postgres` service; its init script creates the `airflow`
  database next to the project database.
- `v_live_vs_baseline` (`warehouse/views/views.sql`) takes the newest live day from
  `agg_machine_day` and compares it with a baseline built from `fact_machine_day`, in one SQL
  statement.
- Grafana has one Postgres datasource, which both the Live and the History dashboards use.

## Why
- Fewer services to start and explain.
- A live day can be compared with the machine's own history in a single view, so Grafana needs
  no join across systems.

## Consequences
- The Airflow DAG reads `live_readings` every 5 minutes on the same server that Spark writes
  to. At 100 machines this is not a problem; at a much larger scale the warehouse would move to
  its own server.
- The warehouse is rebuilt from the CSV files by `make load-reference`, and the live part by
  `make reset-live`, so both can be recreated without touching the other.

## Alternatives
A separate warehouse database or engine was not tried.
