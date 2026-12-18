<p align="center">
  <img src="docs/brand/banner.png" alt="FactorySentinel: real-time predictive maintenance for 100 machines" width="100%">
</p>

<p align="center">
  <a href="https://github.com/mathew27700/FactorySentinel/actions/workflows/ci.yml"><img src="https://github.com/mathew27700/FactorySentinel/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/Kafka-4.4-0B0F14?logo=apachekafka&logoColor=white" alt="Kafka 4.4">
  <img src="https://img.shields.io/badge/Spark-4.2-0B0F14?logo=apachespark&logoColor=E25A1C" alt="Spark 4.2">
  <img src="https://img.shields.io/badge/PostgreSQL-18-0B0F14?logo=postgresql&logoColor=white" alt="PostgreSQL 18">
  <img src="https://img.shields.io/badge/Airflow-3.3-0B0F14?logo=apacheairflow&logoColor=white" alt="Airflow 3.3">
  <img src="https://img.shields.io/badge/Grafana-13-0B0F14?logo=grafana&logoColor=F46800" alt="Grafana 13">
  <img src="https://img.shields.io/badge/license-MIT-FFB020" alt="MIT license">
</p>

<p align="center">
  <b><a href="#how-the-data-flows">How it works</a></b> ·
  <b><a href="#screenshots">Screenshots</a></b> ·
  <b><a href="#quick-start">Quick start</a></b> ·
  <b><a href="#try-it-break-a-machine-on-purpose">Try it</a></b> ·
  <b><a href="#troubleshooting">Troubleshooting</a></b> ·
  <b><a href="docs/contract.md">Contract</a></b>
</p>

**FactorySentinel** watches 100 factory machines as their sensor readings stream in. It validates every event,
raises an alert the moment a machine does something extreme, notices the slow drift that only a 24-hour average
reveals, and compares every machine with **its own** normal. Then it checks itself: against the recorded failures,
and with seven data-quality checks.

It is a graduation project in data engineering: **Kafka → Spark Structured Streaming → PostgreSQL → Grafana and
a purpose-built console**, with an **Airflow**-built star-schema warehouse and **Prometheus** monitoring the pipeline itself,
all started from one `docker compose`.

The data is the [Microsoft Azure Predictive Maintenance](https://www.kaggle.com/datasets/arnabbiswas1/microsoft-azure-predictive-maintenance)
sample dataset (synthetic, 2015): 100 machines, hourly readings of voltage, rotation, pressure and vibration, and 761
recorded failures. January to June is loaded as history; July onward is replayed live at one dataset hour per
real second, **about 100 events a second**.

## How the data flows

<p align="center">
  <a href="docs/infographic/factorysentinel-infographic.png"><img src="docs/infographic/factorysentinel-infographic.png" alt="FactorySentinel infographic: source, ingest, process, store, serve" width="100%"></a>
</p>

*Click the image for full size. The editable source is [docs/infographic/infographic.html](docs/infographic/infographic.html).*

| Stage | What happens | Tools |
|---|---|---|
| **1. Source** | The dataset's hourly readings are split: January to June is history, July to December is replayed live | Kaggle CSV files |
| **2. Ingest** | A simulator turns each reading into a JSON event and publishes it, keyed by machine so one machine's events stay in order. It can break a machine on purpose | Python, Apache Kafka (KRaft) |
| **3. Process** | Every event is checked against 7 rules; bad ones go to a dead-letter topic with the reason. Good ones raise per-reading alerts, feed daily windows (24-hour alerts) and are copied to Parquet | Spark Structured Streaming (PySpark) |
| **4. Store** | Live tables in Postgres, plus a star-schema warehouse that Airflow keeps up to date every 5 minutes, with seven data-quality checks after each load | PostgreSQL, Airflow |
| **5. Serve** | A control-room console and two Grafana dashboards (Live, History). Prometheus collects Kafka traffic metrics | Console (vanilla JS), Grafana, Prometheus |

### Architecture

```mermaid
flowchart LR
    subgraph Live
        SIM[Python simulator] -->|sensor events| K[(Kafka)]
        K --> SS[Spark Structured Streaming]
        SS -->|rejected events| DLQ[(sensor.dlq)]
        SS -->|new alerts| ALT[(sensor.alerts)]
        SS -->|readings, daily windows, alerts| PG[(Postgres)]
        SS -->|valid events| LAKE[(Parquet lake)]
        PG --> CON[FactorySentinel Console]
        PG --> GD[Grafana live dashboard]
    end

    subgraph Batch
        CSV[Dataset CSV files] -->|make load-reference| WH[(Star-schema warehouse)]
        PG --> AF[Airflow]
        AF -->|daily roll-up + data-quality checks| WH
        WH --> GH[Grafana history dashboard]
        WH --> CON
    end

    subgraph Monitoring
        KE[kafka-exporter] --> PR[Prometheus]
        K -.-> KE
        PR --> PUI[Prometheus UI]
    end
```

More detail in [docs/architecture.md](docs/architecture.md).

## What makes it trustworthy

| | |
|---|---|
| :zap: **Live in seconds** | Simulator → Kafka → Spark → Postgres in about 3 seconds (measured), and on screen a moment later |
| :shield: **Nothing lost, nothing doubled** | Spark checkpoints + idempotent upserts. Kill the job mid-stream: every day still has exactly 24 readings |
| :warning: **Bad data is kept and explained** | Seven validation rules; rejects go to a dead-letter topic with the reason, and the job keeps running |
| :chart_with_upwards_trend: **Each machine against its own past** | z-scores against a January–June baseline per machine, not a fleet average |
| :dart: **An honest scorecard** | Over the streamed period, about 99 % of recorded failures had a 24-hour alert in the two days before, and about 28 % of alert days were followed by a failure within three days. Both numbers are shown, always: alerting every day would score 100 % on the first |
| :white_check_mark: **Checks itself** | Seven data-quality checks, run by Airflow every 5 minutes, with a gate that turns the run red |

## Screenshots

### The console

<p align="center"><img src="docs/screenshots/00-console.png" alt="FactorySentinel Console: machine floor, quick insights and alert feed" width="100%"></p>

A purpose-built control-room app on top of the pipeline ([`console/`](console/)), opened like a desktop program:

- **Machine floor**: all 100 machines at once, coloured by distance from their own normal; a ring pulses when an alert fires.
- **Quick insights**: plain-language sentences written from the live numbers every 2 seconds.
- **Sound**: a ping for a warning, a chime for a critical 24-hour alert, a blip for a rejected message, a falling tone when the stream stops (press <kbd>M</kbd>).
- **Built-in guide**: hover any <kbd>!</kbd> to learn what a number means; <kbd>?</kbd> opens the help, <kbd>/</kbd> jumps to a machine.

<p align="center"><img src="docs/screenshots/00-console-machine.png" alt="Machine drawer with live charts, z-scores and fault buttons" width="100%"></p>

Click a machine for its **drawer**: live charts against the machine's normal band, z-scores, recent alerts, and buttons to
**inject a fault** (spike, drift, malformed, late, duplicate).

### Grafana

| Live (refreshes every 5 s) | History (refreshes every 30 s) |
|---|---|
| ![Live dashboard](docs/screenshots/02-live-dashboard.png) | ![History dashboard](docs/screenshots/01-history-dashboard.png) |

The Live dashboard during an injected fault: per-reading alerts for the broken machine and rejected events climbing,
while the job keeps running.

![Live dashboard with injected faults](docs/screenshots/03-live-dashboard-with-faults.png)

### Orchestration and quality

![Airflow DAG warehouse_load](docs/screenshots/07-airflow-dag-warehouse-load.png)

![Data-quality checks](docs/screenshots/06-terminal-quality-checks.png)

![Dead-letter messages](docs/screenshots/05-terminal-dlq-messages.png)

The step-by-step demo script, with timings, is in [docs/demo-run-sheet.md](docs/demo-run-sheet.md).

## Tech stack

| Area | Tool |
|---|---|
| Event transport | Apache Kafka 4.4 (KRaft, single node) |
| Stream processing | Apache Spark 4.2 Structured Streaming (PySpark) |
| Storage | PostgreSQL 18, Parquet |
| Orchestration | Apache Airflow 3.3 |
| Front end | FactorySentinel Console (vanilla JS, Web Audio), Grafana 13 |
| Monitoring | Prometheus, kafka-exporter |
| Runtime | Docker Compose |
| Quality | ruff, pytest, pre-commit, GitHub Actions, protected `main` |

## Quick start

**You need:** [Docker Desktop](https://www.docker.com/products/docker-desktop/) with **at least 8 GB of RAM** assigned
(on Windows, use WSL 2 and run every command below in the Ubuntu terminal, with the project **inside your WSL home**, not under `/mnt/c`),
`make`, `git`, Python 3, internet access on the first run (images and Spark packages are downloaded), free ports
3000, 4040, 5432 and 8090 (plus 8081 and 9090 for `make up-all`), and a free [Kaggle](https://www.kaggle.com) account
(the dataset is not stored in git).

**1. Get the code and your settings**

```bash
git clone https://github.com/mathew27700/FactorySentinel.git
cd FactorySentinel
cp .env.example .env              # then open .env and replace every change_me
```

Use letters and digits only in the passwords, and set them **before the first** `make up`
(Postgres only reads its password when its volume is first created).

**2. Start the core services** (Kafka, Postgres, Grafana) and create the topics and tables

```bash
make up
make ps                           # wait until kafka and postgres say "healthy" (about 30 seconds)
make topics                       # the three Kafka topics
make db-init                      # every table and view
```

**3. Get the dataset** into `data/raw/` (git-ignored). Either create a Kaggle token (Kaggle, Settings, API) and run

```bash
python3 -m venv .venv && . .venv/bin/activate && pip install kaggle
mkdir -p ~/.kaggle && cp /mnt/c/Users/<you>/Downloads/kaggle.json ~/.kaggle/ && chmod 600 ~/.kaggle/kaggle.json
scripts/download_data.sh
```

or download the zip of
[`arnabbiswas1/microsoft-azure-predictive-maintenance`](https://www.kaggle.com/datasets/arnabbiswas1/microsoft-azure-predictive-maintenance)
yourself, create the folder with `mkdir -p data/raw` and unzip the five `PdM_*.csv` files into it. Then load the history half of the warehouse:

```bash
make load-reference
```

**4. Start the live stream and the console.** The first build takes a few minutes, and Spark needs about a minute
before readings appear. Watch it start with `make logs s=streaming`; if the simulator keeps restarting, `data/raw` is
empty (go back to step 3).

```bash
make stream                       # simulator + Spark job
make console                      # the console on http://localhost:8090
```

**5. Open it**

| Service | URL | Started by |
|---|---|---|
| **Console** | http://localhost:8090 | `make console` |
| Grafana | http://localhost:3000 (user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env`), folder **FactorySentinel** | `make up` |
| Spark UI | http://localhost:4040 | `make stream` |
| Airflow | http://localhost:8081 (user `admin`, password `AIRFLOW_ADMIN_PASSWORD` from `.env`) | `make up-all` |
| Prometheus | http://localhost:9090 | `make up-all` |
| Postgres | `localhost:5432` (`make psql` opens a prompt) | `make up` |
| Kafka, from the host | `localhost:29092` | `make up` |

**6. Check that it works.** Within about two minutes the console's status light turns **LIVE**, "Readings / second"
shows about 100, and the machine floor fills with green squares. From a terminal: `make quality` prints the seven
data-quality checks.

Optional: `make up-all` also starts **Airflow** and **Prometheus** (about 6 GB of Docker RAM). The DAG is created paused;
unpause it with `docker compose exec airflow airflow dags unpause warehouse_load`. A Spark master and worker are
available with `docker compose --profile cluster up -d`. To stop everything: `make down` (your data volumes are kept).

## Try it: break a machine on purpose

Click a machine in the console, then a fault button under **Break it on purpose**, or from the terminal:

```bash
python3 scripts/inject_fault.py --machine 7 --type spike --seconds 30
python3 scripts/inject_fault.py --clear
```

| Type | What the simulator does | What you should see |
|---|---|---|
| `spike` | `volt` x1.5 and `vibration` x1.7 on every reading of the machine | Per-reading alerts such as `HIGH_VOLT` and `HIGH_VIBRATION` |
| `drift` | `vibration` x1.35 for as long as it lasts | A 24-hour alert such as `VIBRATION_HIGH_24H`, not one alert per reading |
| `malformed` | Sends a broken message instead of each reading | Rows in `rejected_events` and messages on `sensor.dlq`; the job keeps running |
| `late` | Holds the machine's events back and sends them all when the fault ends | The readings are in `live_readings` but missing from that day's window in `agg_machine_day` |
| `duplicate` | Sends every event twice | Still one row per machine and time |

Results of each fault on a real run are in [docs/faults.md](docs/faults.md).

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `docker: command not found` in WSL | Start Docker Desktop and enable **Settings → Resources → WSL integration** for your Ubuntu distro |
| Console says **STALE** or **OFFLINE**, or the check `stream_is_stale` fails | The stream is not running. `make stream`. Spark needs about a minute to start; follow it with `make logs s=streaming`. The simulator replays the second half of 2015 once (about 75 minutes) and then stops, so run `make stream` again, or `make reset-live` then `make stream`, to start over |
| Grafana's **FactorySentinel** folder is empty, or injected faults change nothing, after Docker restarted | A stale folder mount. `docker compose up -d --force-recreate grafana console simulator` |
| No readings and the logs complain about a missing topic | `make topics`, then `make stream` |
| You want a clean run | `make reset-live`, then `make stream`. It empties live tables, topics and Spark state; the warehouse history stays |
| `PermissionError` from `scripts/inject_fault.py` | The console container created `runtime/faults.json` as root. `rm runtime/faults.json` once, or use the fault buttons in the console |
| Out of memory, containers killed | Give Docker Desktop at least 8 GB, and skip `make up-all` unless you need Airflow |

## Commands

| Command | What it does |
|---|---|
| `make up` | Start Kafka, Postgres and Grafana |
| `make up-all` | Also start Airflow and Prometheus |
| `make down` | Stop everything (data volumes are kept) |
| `make topics` | Create the three Kafka topics (safe to re-run) |
| `make db-init` | Create every table and view (safe to re-run) |
| `make load-reference` | Load the dataset CSV files and the history half of the warehouse |
| `make stream` | Build and start the simulator and the Spark job |
| `make console` | Build and start the console on http://localhost:8090 |
| `make app` | The same, opened in its own window (WSL and Edge). On Windows you can also double-click `FactorySentinel.cmd` |
| `make seed` | Fill the live tables with replayed data, to build dashboards without the stream |
| `make reset-live` | Empty the live tables, topics and Spark state for a fresh run (history is kept) |
| `make quality` | Run the data-quality checks; exits with an error if any fails (including `stream_is_stale` when the simulator is not running) |
| `make psql` | SQL prompt on the project database |
| `make logs s=<service>` | Follow the logs of one service |
| `make test`, `make lint` | Unit tests, `ruff check`. For contributors: `python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt` first |

## Look at the data

```bash
make psql
```

```sql
SELECT machine_id, rule, scope, severity, event_time FROM alerts ORDER BY event_time DESC LIMIT 10;
SELECT reason, count(*) FROM rejected_events GROUP BY 1 ORDER BY 2 DESC;
SELECT * FROM v_alert_scorecard;
```

To read a Kafka topic (`sensor.raw`, `sensor.dlq`, `sensor.alerts`):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sensor.dlq --from-beginning --max-messages 3
```

## Project structure

```
simulator/    Sensor event generator (replays the dataset, can inject faults)
streaming/    Spark Structured Streaming job and its validation rules
warehouse/    SQL: ddl/ (tables), load/ (history and roll-up), views/, quality/, dev/ (seed data)
airflow/      Airflow DAG (warehouse_load)
console/      The FactorySentinel Console: a small Python API and a single-page app
monitoring/   Prometheus config, Grafana provisioning and dashboards
tests/        Unit tests
docs/         Architecture, contract, decisions, fault results, infographic, screenshots, brand
scripts/      Helper scripts behind the make commands
data/         Dataset CSV files and Spark output (git-ignored)
runtime/      Control file for injected faults (git-ignored)
```

## Documentation

| File | What is in it |
|---|---|
| [docs/infographic/](docs/infographic/) | The one-page infographic of the whole pipeline |
| [docs/architecture.md](docs/architecture.md) | How the three paths fit together |
| [docs/contract.md](docs/contract.md) | Topics, validation and alert rules, tables, ports, environment variables |
| [docs/event-schema.md](docs/event-schema.md) | The sensor event |
| [docs/validation-rules.md](docs/validation-rules.md), [docs/processing.md](docs/processing.md) | The seven validation rules and how Spark processes the stream |
| [docs/data-profile.md](docs/data-profile.md) | What the dataset contains |
| [docs/faults.md](docs/faults.md) | What each injected fault does on a real run |
| [docs/demo-run-sheet.md](docs/demo-run-sheet.md) | Step-by-step demo with timings, commands and likely questions |
| [docs/decisions/](docs/decisions/) | Why we chose what we chose |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Branches, commits and pull requests |

## Team

| | Part | Stack |
|---|---|---|
| **Omar Khaled** | Simulator and ingestion | Python, pandas, kafka-python, Kafka (KRaft) |
| **Ahmed Amr** | Stream processing | Spark Structured Streaming, PySpark, Prometheus |
| **Kerollos Gerges** | Storage and warehouse | PostgreSQL, SQL, star schema, data quality |
| **Mathew** | Front end and DevOps (lead) | Docker Compose, CI, Grafana, Airflow, the console |

## License

[MIT](LICENSE)
