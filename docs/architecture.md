# Architecture

FactorySentinel has three paths: a **live** path that processes sensor events as they arrive, a
**batch** path that builds a warehouse for historical analysis, and a **monitoring** path that
watches the pipeline itself.

<p align="center"><a href="infographic/factorysentinel-infographic.png"><img src="infographic/factorysentinel-infographic.png" alt="FactorySentinel infographic" width="100%"></a></p>

```mermaid
flowchart LR
    subgraph Live
        SIM[Python simulator] -->|sensor events| K[(Kafka)]
        K --> SS[Spark Structured Streaming]
        SS -->|rejected events| DLQ[(sensor.dlq)]
        SS -->|new alerts| ALT[(sensor.alerts)]
        SS -->|readings, daily windows, alerts| PG[(Postgres)]
        SS -->|valid events| LAKE[(Parquet lake)]
        PG --> GD[Grafana live dashboard]
    end

    subgraph Batch
        CSV[Dataset CSV files] -->|make load-reference| WH[(Star-schema warehouse)]
        PG --> AF[Airflow]
        AF -->|daily roll-up + data-quality checks| WH
        WH --> GH[Grafana history dashboard]
    end

    subgraph Monitoring
        KE[kafka-exporter] --> PR[Prometheus]
        K -.-> KE
        PR --> PUI[Prometheus UI]
    end
```

## The data

The source is the Azure Predictive Maintenance dataset: 100 machines, one reading an hour from
2015-01-01 to 2016-01-01, plus recorded failures ([why this dataset](decisions/001-datasource.md),
[what is in it](data-profile.md)). It is split at 2015-07-01:

- **History**, January to June 2015, is loaded straight from the CSV files into the warehouse
  (`make load-reference`).
- **Stream**, from 2015-07-01, is replayed by the simulator at one dataset hour per real second
  (`SIM_SPEED=3600` in `.env`). That is 100 events a second and one dataset day every 24
  seconds, so the second half of the year takes about 75 minutes.

The fields of an event are in [event-schema.md](event-schema.md). Topic names, validation and
alert rules, table names and ports are fixed in [contract.md](contract.md).

## Live path

The simulator reads the dataset and publishes one JSON event per reading to the Kafka topic
`sensor.raw` (3 partitions). The key is `machine_id`, so one machine's events always land in the
same partition and stay in order. It can also break a machine on purpose
(`scripts/inject_fault.py`; results in [faults.md](faults.md)).

One Spark Structured Streaming job reads `sensor.raw` with three queries, each with its own
checkpoint folder:

1. **Readings.** Every 2 seconds, a micro-batch is split into good and bad events using the
   validation rules in the contract. Valid readings are upserted into `live_readings`, and the
   per-reading alert rules (one extreme value) write new rows to `alerts` and to the topic
   `sensor.alerts`. Rejected events go to `rejected_events` and to `sensor.dlq` with the reason
   and the original text. A bad event never stops the job.
2. **Daily windows.** Valid events are grouped per machine and dataset day. A day is finished
   when the watermark, which runs 2 hours behind the newest event, passes its end. A finished
   day becomes one row in `agg_machine_day`, and the 24-hour rules (the daily average has
   shifted; only days with at least 20 readings are judged) can raise an alert.
3. **Parquet lake.** Valid events are appended once a minute to Parquet files partitioned by
   date. It is a raw copy of the good events; nothing reads it yet.

Every Postgres write is idempotent (`ON CONFLICT`), so restarting the job does not duplicate
rows. The Grafana **Live** dashboard reads these tables.

## Batch path

`make load-reference` loads the five CSV files into `stg_*` staging tables, then builds the
dimensions (`dim_machine`, `dim_date`), one `fact_machine_day` row per machine and day for the
history half (`load_source = 'history'`), and `fact_failure` with the recorded failures.

For the streamed days, the Airflow DAG `warehouse_load` runs every 5 minutes in three tasks (it is
created paused, so unpause it first):

1. `load_fact_from_stream` rolls `live_readings` and `alerts` up into `fact_machine_day`
   (`load_source = 'stream'`).
2. `store_quality_results` saves the result of every data-quality check in `dq_results`.
3. `quality_gate` fails the run, so Airflow shows it red, if any check except `stream_is_stale`
   has failed rows.

The views (`v_machine_baseline`, `v_live_vs_baseline`, `v_failure_detection`,
`v_alert_scorecard`, `v_quality_checks`) compare a streamed day with the machine's own history
and check whether alerts came before a recorded failure. The Grafana **History** dashboard reads
`v_alert_scorecard`, the fact tables and `dq_results`; the last panel of the **Live** dashboard
reads `v_live_vs_baseline`.

## Monitoring path

Prometheus scrapes `kafka-exporter`, which reports the offsets of every topic and partition.
From these Grafana can show the message rate of each topic and whether the pipeline is healthy,
separate from the business dashboards. The Spark job keeps its own read position in its
checkpoint instead of a Kafka consumer group, so `kafka-exporter` has no consumer lag for it.
