# Demo run sheet

About 12 minutes, plus questions. Run every command from the repo root in the Ubuntu (WSL) terminal.
Grafana: user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env`.

## Before the demo (10 minutes ahead)

| # | Do | Check |
|---|---|---|
| 1 | Open Docker Desktop with 8 GB of RAM assigned and close other heavy apps (the stream needs about 4 to 5 GB, Airflow adds more) | Engine running |
| 2 | `make up && make topics && make db-init` | `docker compose ps` shows kafka, postgres, grafana healthy |
| 3 | `scripts/psql.sh -At -c "SELECT count(*) FROM fact_machine_day WHERE load_source = 'history'"` | `18100`. If `0`, run `make load-reference` (needs the CSV files in `data/raw/`) |
| 4 | `make reset-live`, then `make seed`, then `scripts/psql.sh -q -f - < warehouse/load/03_from_stream.sql` | History now has the streamed half too (75 dataset days, replayed instantly) |
| 5 | Open Grafana: dashboards **Live** (`/d/fs-live`) and **History** (`/d/fs-history`), History with machine 83 | If a dashboard list is empty after a Docker restart: `docker compose restart grafana` |
| 6 | Optional, for the Airflow step: `make up-all`, then `docker compose exec airflow airflow dags unpause warehouse_load` (the DAG is created paused) | http://localhost:8081 |

## The demo

| Time | You do | You say | You should see |
|---|---|---|---|
| 0:00 | Show the diagram in the README | A simulator replays the second half of 2015 from 100 machines at one dataset hour per second. Spark validates, alerts and aggregates. Postgres, a warehouse with the first half of the year, and Grafana on top. | |
| 1:00 | Show the **History** dashboard (machine 83) | This is what the warehouse knows: failures in the period, how many we warned about in the 2 days before, and each machine's daily averages. | ![History](screenshots/01-history-dashboard.png) |
| 2:30 | `make reset-live` then `make stream` | The live path starts from an empty state. Spark needs about a minute to start. | `docker compose ps`: simulator and streaming up |
| 3:00 | While Spark starts, explain the three paths (README or `docs/architecture.md`) | Live, batch and monitoring. | |
| 4:00 | Show the **Live** dashboard | About 100 readings a second, the dataset clock moving one hour a second, the latest alerts, rejected events (none yet). | ![Live](screenshots/02-live-dashboard.png) |
| 5:00 | Break things: `python3 scripts/inject_fault.py --machine 7 --type spike --seconds 40`, then `--machine 3 --type malformed --seconds 40`, then `--machine 5 --type late --seconds 40` | A spike is one extreme value, malformed is a broken message, late holds a machine's events back and sends them together. | |
| 6:00 | Show **Live** again (wait about a minute after the faults) | Per-reading alerts for machine 7. Rejected events go up while the job keeps running. | ![Live with faults](screenshots/03-live-dashboard-with-faults.png) |
| 7:00 | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic sensor.dlq --from-beginning --max-messages 3` | A bad event is never dropped: it goes to the dead-letter topic with the reason and the original text. | ![DLQ](screenshots/05-terminal-dlq-messages.png) |
| 8:00 | `make quality` | Two checks fail, and they are exactly our faults: `incomplete_day` (malformed and late events missing from their day) and `window_does_not_match_readings` (the late events). The other checks pass. It exits with an error on purpose. | ![Quality](screenshots/06-terminal-quality-checks.png) |
| 9:00 | Restart test: `docker compose kill streaming`, then `docker compose up -d streaming`. After about 90 seconds run `scripts/psql.sh -c "SELECT count(*) AS rows, count(DISTINCT (machine_id, event_time)) AS distinct_rows FROM live_readings"` | We killed the job in the middle of a run. Checkpoints and upserts mean nothing is lost or counted twice: `rows` equals `distinct_rows`. | Both numbers equal and still growing |
| 10:30 | Optional, with Airflow: open the DAG `warehouse_load` | It rolls the finished days into the warehouse every 5 minutes and runs the checks. After the faults, `quality_gate` turns red: that is the gate doing its job. | ![Airflow](screenshots/07-airflow-dag-warehouse-load.png) |
| 11:30 | Wrap up | Three things: nothing is lost or counted twice, bad data is kept and explained, and we can compare a day with the machine's own history. | |

After the demo: `python3 scripts/inject_fault.py --clear` and `make down`.

## Questions you may get

| Question | Short answer |
|---|---|
| What happens to a bad event? | Seven validation rules (`docs/contract.md` section 3). A failing event goes to `sensor.dlq` and to `rejected_events` with the first rule it broke. The job never stops. |
| What if Spark restarts? | It continues from its checkpoint, and every Postgres write is an upsert on a natural key. We killed it and restarted it: 19,200 rows and 19,200 distinct keys (`docs/faults.md`, decision 005). |
| What is the watermark for? | It decides when a day is finished: 2 hours behind the newest event. Events later than that stay in `live_readings` but not in the daily window, and `make quality` flags it (decision 006). |
| Why daily windows? | The alert rules are about a machine's 24-hour average, and a dataset day has 24 hourly readings. |
| Are duplicates counted twice? | No in Postgres (`ON CONFLICT`) and not in the windows. The Parquet lake does keep them, and nothing reads the lake yet. |
| Is it exactly-once? | No. It is at-least-once plus idempotent writes. Messages on `sensor.dlq` and `sensor.alerts` could repeat after a crash in the middle of a batch; we did not test that (decision 005). |
| Can it keep up? | At 100 events a second on 2 cores, yes, with a modest margin (decision 003). Raising `SIM_SPEED` is what would break it first. |
| Why 3 partitions and `machine_id` as the key? | One machine's events stay in order in one partition, and Spark can read in parallel (decision 002). |

## If something goes wrong

| Problem | Fix |
|---|---|
| Dashboards are empty after a Docker restart | `docker compose restart grafana` (the provisioning files were not mounted yet) |
| No readings after 2 minutes | `docker compose logs --tail=30 streaming`, then `make reset-live && make stream` |
| Docker runs out of memory | `make down`, close other apps, `make up`, `make stream` (skip Airflow) |
| History is empty | Run step 4 of the checklist (`make seed` and the roll-up) |
| The dataset is missing | Put the five `PdM_*.csv` files in `data/raw/` and run `make load-reference` |
