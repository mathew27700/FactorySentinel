# Decision 003: Spark runs in local mode

**Date:** 2026-12-11
**Status:** Proposed. Written from the code on `main`; Mathew and Omar should confirm the reasons.
**Decision:** The streaming job runs with `SPARK_MASTER=local[2]` inside the `streaming`
container, with a 1 GB driver. A Spark master and worker exist in the compose `cluster` profile
and are off by default.

## What the repo shows
- `docker-compose.yml`: the `streaming` service passes `--master ${SPARK_MASTER:-local[2]}` and
  `--driver-memory 1g`. Its comment says that `local[2]` runs the driver and the executors
  inside that one container, and that `spark://spark-master:7077` selects the cluster profile.
- The `spark-master` and `spark-worker` services (worker: 2 cores, 2 GB) sit behind the
  `cluster` profile.
- The Makefile notes that `make up-all` needs about 6 GB of RAM for Docker.

## Why
One container instead of three keeps the whole stack, Kafka, Postgres, Grafana, Airflow and
Prometheus included, inside the 8 GB that a laptop can give Docker.

## Consequences
- The job has 2 cores and 1 GB. Measured with Spark's own streaming metrics on the dev laptop
  at 100 events a second: it keeps up, but the main query needs about 1.5 s of every 2 s batch
  (it can process about 1.2 to 2.2 times the rows that arrive). If `SIM_SPEED` is raised, this
  is the first limit that shows.
- We did not run the `cluster` profile while writing this decision, so it is available but
  untested.
