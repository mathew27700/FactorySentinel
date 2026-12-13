# FactorySentinel

Real-time IoT sensor pipeline: Kafka + Spark Structured Streaming + Airflow warehouse +
Prometheus/Grafana monitoring, all run with Docker Compose.

A simulator replays the second half of 2015 from the Azure Predictive Maintenance dataset (100
machines, one reading an hour) at one dataset hour per real second. The Spark job validates every
event, raises alerts, rolls the readings up per machine and day, and keeps a Parquet copy. The
first half of 2015 and the recorded failures sit in a star-schema warehouse, so the dashboards
can compare a machine today with its own normal, and check whether our alerts came before a
failure.

## Architecture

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
        PR --> GM[Grafana pipeline dashboard]
    end
```

More detail in [docs/architecture.md](docs/architecture.md).

## What it looks like

![Live dashboard](docs/screenshots/02-live-dashboard.png)

![History dashboard](docs/screenshots/01-history-dashboard.png)

The demo script, with timings and the screenshots of each step, is in
[docs/demo-run-sheet.md](docs/demo-run-sheet.md).

## Tech stack

| Area | Tool |
|---|---|
| Event transport | Apache Kafka (KRaft, single node) |
| Stream processing | Apache Spark Structured Streaming (PySpark) |
| Storage | PostgreSQL, Parquet |
| Orchestration | Apache Airflow |
| Monitoring | Prometheus, kafka-exporter, Grafana |
| Runtime | Docker Compose |
| Quality | ruff, pytest, pre-commit, GitHub Actions |

## Quick start

**Prerequisites:** Docker Desktop with at least 8 GB of RAM assigned (`make up-all` needs about
6 GB of it), `make`, Python 3.11 for the local tools, and a Kaggle account (the dataset is not in
git).

**1. Set up and start the core services** (Kafka, Postgres, Grafana):

```bash
cp .env.example .env              # then set your own passwords
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
make up
make topics                       # the three Kafka topics
make db-init                      # every table and view
```

**2. Get the dataset** into `data/raw/` (git-ignored). Either create a Kaggle token
(Kaggle, Settings, API) and run `scripts/download_data.sh`, or download the zip of
[`arnabbiswas1/microsoft-azure-predictive-maintenance`](https://www.kaggle.com/datasets/arnabbiswas1/microsoft-azure-predictive-maintenance)
yourself and unzip the five `PdM_*.csv` files into `data/raw/`. Then load the history half of
the warehouse:

```bash
make load-reference
```

**3. Start the live path** (simulator and Spark job; the first build takes a few minutes and the
job needs about a minute to start before readings appear):

```bash
make stream
```

Open Grafana, folder **FactorySentinel**, dashboard **Live**.

| Service | URL | Started by |
|---|---|---|
| Grafana | http://localhost:3000 (user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env`) | `make up` |
| Postgres | `localhost:5432` (`make psql` opens a prompt) | `make up` |
| Kafka, from the host | `localhost:29092` | `make up` |
| Spark UI | http://localhost:4040 | `make stream` |
| Airflow | http://localhost:8081 (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env`) | `make up-all` |
| Prometheus | http://localhost:9090 | `make up-all` |

The default Spark job runs inside one container (`SPARK_MASTER=local[2]` in `.env`). A Spark
master (http://localhost:8080) and worker are available with the `cluster` profile:
`docker compose --profile cluster up -d`.

### Commands

| Command | What it does |
|---|---|
| `make up` | Start Kafka, Postgres and Grafana |
| `make up-all` | Start everything: Kafka, Postgres, Grafana, the stream (simulator and Spark job), Airflow and Prometheus |
| `make down` | Stop everything (data volumes are kept) |
| `make topics` | Create the three Kafka topics (safe to re-run) |
| `make db-init` | Create every table and view (safe to re-run) |
| `make load-reference` | Load the dataset CSV files and the history half of the warehouse |
| `make seed` | Fill the live tables with replayed data, to build dashboards without the stream |
| `make stream` | Build and start the simulator and the Spark job |
| `make reset-live` | Empty the live tables, topics and Spark state for a fresh run (history is kept) |
| `make quality` | Run the data-quality checks; exits with an error if any fails |
| `make psql` | SQL prompt on the project database |
| `make logs s=<service>` | Follow the logs of one service |
| `make test`, `make lint` | Unit tests, `ruff check` |

## Project structure

```
simulator/    Sensor event generator (replays the dataset, can inject faults)
streaming/    Spark Structured Streaming job and its validation rules
warehouse/    SQL: ddl/ (tables), load/ (history and roll-up), views/, quality/, dev/ (seed data)
airflow/      Airflow DAG (warehouse_load)
monitoring/   Prometheus config, Grafana provisioning and dashboards
tests/        Unit and integration tests
docs/         Architecture, contract, decisions, fault results, screenshots
scripts/      Helper scripts behind the make commands
data/         Dataset CSV files and Spark output (git-ignored)
runtime/      Control file for injected faults (git-ignored)
```

## Usage

### Watch a run

With `make stream` running, Grafana (folder **FactorySentinel**) has two dashboards:

- **Live** (refreshes every 5 s): readings per second, seconds since the last reading, alerts
  and rejected events in the last 5 minutes, the four sensors, the latest alerts, and which
  machines are furthest from their own normal.
- **History** (refreshes every 30 s): recorded failures, how many of them we warned about in the
  2 days before, daily averages per machine (pick one at the top), failures per month by
  component, and the latest data-quality results.

The Spark UI at http://localhost:4040 shows the streaming queries. One dataset day takes 24
seconds, so the whole second half of 2015 takes about 75 minutes.

### Break a machine on purpose

```bash
python scripts/inject_fault.py --machine 7 --type spike --seconds 30
python scripts/inject_fault.py --clear
```

| Type | What the simulator does | What you should see |
|---|---|---|
| `spike` | `volt` x1.5 and `vibration` x1.7 on every reading of the machine | Per-reading alerts such as `HIGH_VOLT` and `HIGH_VIBRATION` |
| `drift` | `vibration` x1.35 for as long as it lasts | A 24-hour alert such as `VIBRATION_HIGH_24H`, not one alert per reading |
| `malformed` | Sends a broken message instead of each reading | Rows in `rejected_events` and messages on `sensor.dlq`; the job keeps running |
| `late` | Holds the machine's events back and sends them all when the fault ends | The readings are in `live_readings` but missing from that day's window in `agg_machine_day` |
| `duplicate` | Sends every event twice | Still one row per machine and time |

Results of each fault on a real run are in [docs/faults.md](docs/faults.md).

### Check the data

```bash
make quality
```

This runs the checks in the `v_quality_checks` view, stores the result in `dq_results` and exits
with an error if any check fails. With `make up-all`, the Airflow DAG `warehouse_load` (http://localhost:8081) does the same every
5 minutes after it rolls the finished days of `live_readings` up into `fact_machine_day`. The DAG is
created paused: unpause it in the UI or with
`docker compose exec airflow airflow dags unpause warehouse_load`. A run turns red when a check has
failed rows.

### Look at the data

```bash
make psql
```

```sql
SELECT machine_id, rule, scope, severity, event_time FROM alerts ORDER BY event_time DESC LIMIT 10;
SELECT reason, count(*) FROM rejected_events GROUP BY 1 ORDER BY 2 DESC;
```

To read the Kafka topics (`sensor.raw`, `sensor.dlq`, `sensor.alerts`):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sensor.dlq --from-beginning --max-messages 3
```

### Start over

```bash
make reset-live
make stream
```

`make reset-live` stops the stream and empties the live tables, topics, Spark checkpoints and the
Parquet lake. The warehouse history stays.

### Run the tests

```bash
make test
make lint
```

## More documentation

| File | What is in it |
|---|---|
| [docs/architecture.md](docs/architecture.md) | How the three paths fit together |
| [docs/contract.md](docs/contract.md) | Topics, validation and alert rules, tables, ports, environment variables |
| [docs/event-schema.md](docs/event-schema.md) | The sensor event |
| [docs/data-profile.md](docs/data-profile.md) | What the dataset contains |
| [docs/faults.md](docs/faults.md) | What each injected fault does on a real run |
| [docs/demo-run-sheet.md](docs/demo-run-sheet.md) | Step-by-step demo with timings, commands and likely questions |
| [docs/decisions/](docs/decisions/) | Why we chose what we chose |

## Team

- Mathew
- Omar Khaled
- Ahmed
- Kerollos Gerges

## License

[MIT](LICENSE)
