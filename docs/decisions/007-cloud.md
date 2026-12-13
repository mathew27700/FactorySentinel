# Decision 007: everything runs locally; the cloud is an optional copy

**Date:** 2026-12-13
**Status:** Proposed. Written from the code on `main`; the team should confirm that the cloud
part is dropped for the final demo.
**Decision:** The whole pipeline runs on one laptop in Docker: Kafka, Spark, Postgres, Grafana,
Airflow and Prometheus. Nothing runs in Microsoft Fabric or Azure. The code can send a copy of
the clean events to a cloud endpoint, but that is switched off and has not been tested.

## What the repo shows
- `streaming/jobs/job.py`, `process_batch`: when `CLOUD_BOOTSTRAP` is set, the clean events of
  each batch are also written to the Kafka-compatible endpoint `CLOUD_TOPIC` (Fabric
  Eventstream or Azure Event Hubs), with SASL_SSL and the connection string in
  `CLOUD_SASL_PASSWORD`. When it is empty (the default), nothing leaves the laptop.
- `simulator/simulator.py` and `kafka_options()` in `job.py`: with
  `KAFKA_SECURITY_PROTOCOL=SASL_SSL` and `KAFKA_SASL_PASSWORD`, the simulator and the job use a
  cloud endpoint instead of local Kafka.
- `pg_connect()` in `job.py` reads `POSTGRES_HOST` and `POSTGRES_SSLMODE`, so the live tables
  could live in Azure Database for PostgreSQL.
- `docs/contract.md`, section 7, lists these variables. `.env.example` does not set them.

## Options considered
- **No cloud (chosen).** Nothing to set up and nothing to pay for. Everything the project is
  graded on, the stream, validation, idempotent writes, windows, alerts, the warehouse and the
  checks, is code we can run, test and explain.
- **Power BI Desktop on the local Postgres.** About 20 minutes and no cloud capacity, but
  Windows only and still on the laptop, so not really shared.
- **A Fabric layer on top:** the job copies clean events to an Eventstream, and an Eventhouse,
  a Real-Time Dashboard and an Activator alert (a Teams message or an email) work from that
  copy. The local pipeline stays the system that is graded. Needs a Fabric capacity and setup
  time.
- **Moving parts into the cloud** (Spark into a notebook, Postgres into Fabric). Rejected: the
  validation, dead-letter handling and upserts are easier to test and explain as our own code,
  and a notebook stream consumes capacity for as long as it runs.

## Why
The brief is about building and explaining a streaming pipeline, and the local stack does all
of it within the 8 GB a laptop gives Docker. The cloud would add a shareable link and phone
notifications, but not a part of the pipeline we do not already have.

## Consequences
- No Power BI report and no link that works without the laptop: the demo runs on one screen.
- The cloud hooks exist but have never been run. Before relying on them, test them against a
  real Eventstream or Event Hubs endpoint.

## With more time
The Fabric layer: point `CLOUD_BOOTSTRAP` at an Eventstream, store the copy in an Eventhouse,
build a Real-Time Dashboard on it, and add an Activator rule that sends a Teams message for every
24-hour alert. The local pipeline would stay unchanged.
