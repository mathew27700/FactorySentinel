# Processing: how the Spark job works

Owner: Ahmed (Processing). Code: `streaming/jobs/job.py` and `streaming/jobs/validate.py`.
Names, rules and thresholds come from [contract.md](contract.md); the validation rules are
explained in [validation-rules.md](validation-rules.md).

## In one paragraph

One Spark Structured Streaming job reads every message from the Kafka topic `sensor.raw`. It
checks each message, sends the broken ones to a dead-letter topic with the reason, stores the
good readings in Postgres, raises an alert when one reading is extreme, summarises each machine
per dataset day and raises a stronger alert when a whole day looks wrong, and keeps a raw copy of
the good events in a Parquet lake. If the job is killed and restarted, nothing is lost and
nothing is stored twice.

```mermaid
flowchart LR
    K[("sensor.raw")] --> V{"validate"}
    V -->|bad| R[("rejected_events")]
    V -->|bad| D[("sensor.dlq")]
    V -->|good| L[("live_readings")]
    V -->|good| A1["per-reading rules"]
    A1 --> AL[("alerts + sensor.alerts")]
    V -->|good| W["daily windows, watermark 2 h"]
    W --> AG[("agg_machine_day")]
    W --> A2["24-hour rules"]
    A2 --> AL
    V -->|good| P[("Parquet lake")]
```

## Two clocks

| Field | Clock | Used for |
|---|---|---|
| `event_time` | Dataset time (2015), one reading per machine per hour | Windows, watermark, alert ids, the warehouse |
| `ingest_time` | Real time, when the simulator sent the event | The Live dashboard, freshness |

The simulator replays one dataset hour per real second (`SIM_SPEED=3600`), so one dataset day
passes every 24 seconds. The Spark session runs in UTC (`spark.sql.session.timeZone`), so
timestamps are never shifted.

## Three queries

The job starts three streaming queries on the same Kafka source. Each has its own checkpoint
folder under `CHECKPOINT_PATH`, so each remembers on its own how far it has read.

| Query | Trigger | What it does | Writes to |
|---|---|---|---|
| `main` | every 2 s | Validates every message; stores readings, rejects and per-reading alerts | `live_readings`, `rejected_events`, `sensor.dlq`, `alerts`, `sensor.alerts` |
| `windows` | every 5 s | One row per machine per finished dataset day; 24-hour alerts | `agg_machine_day`, `alerts`, `sensor.alerts` |
| `lake` | every 1 min | Appends good events as Parquet, one folder per date | `LAKE_PATH/readings/date=YYYY-MM-DD/` |

Kafka is read from the earliest offset, at most 5,000 messages per trigger
(`maxOffsetsPerTrigger`), so after a long stop the job catches up in steady steps instead of one
huge batch.

### 1. `main`: validate and store

For each micro-batch (`process_batch`):

1. Every message gets a reason from `reject_reason` (`None` means valid). The batch is cached,
   because it is used several times.
2. **Rejected** messages: one row in `rejected_events` and one message on `sensor.dlq` with the
   reason and the original text.
3. **Valid** messages are parsed into typed columns. Readings repeated inside the same batch
   are dropped, then upserted into `live_readings` on `(machine_id, event_time)`.
4. **Per-reading rules** run on the valid readings. Each broken rule gives one alert, with
   severity `warning` and scope `reading`:

   | Rule | Condition |
   |---|---|
   | `HIGH_VOLT` | `volt` > 240 |
   | `LOW_ROTATION` | `rotate` < 210 |
   | `HIGH_PRESSURE` | `pressure` > 150 |
   | `HIGH_VIBRATION` | `vibration` > 65 |

   The thresholds are about 4.5 standard deviations from the fleet mean in
   [data-profile.md](data-profile.md), so normal data almost never crosses them.

### 2. `windows`: daily summaries and drift

A fixed threshold misses a slow problem: a machine whose vibration creeps up by 30% never
crosses 65 in a single reading. So the second rule looks at the **average of a whole day**.

- Valid readings get a **watermark of 2 hours** on `event_time`, readings repeated for the same
  machine and time are dropped, and they are grouped into **1-day tumbling windows** per machine.
- For each window: count, the average of every sensor, `max_volt`, `min_rotate`,
  `max_pressure` and `max_vibration`.
- Output mode is **append**: a day is written **once**, when the watermark has passed its end,
  so Postgres never holds a half-finished day.
- **24-hour rules**, severity `critical`, scope `day`. Only days with at least 20 of their 24
  readings are judged, so a day with a gap is not called abnormal by mistake:

  | Rule | Condition | Failure it usually comes before |
  |---|---|---|
  | `VOLT_HIGH_24H` | daily average `volt` > 185 | comp1 |
  | `ROTATION_LOW_24H` | daily average `rotate` < 410 | comp2 |
  | `PRESSURE_HIGH_24H` | daily average `pressure` > 112 | comp3 |
  | `VIBRATION_HIGH_24H` | daily average `vibration` > 46 | comp4 |

**Why daily windows and not 1-minute windows (as the first plan said):** the dataset has exactly
one reading per machine per hour, so a 1-minute event-time window would hold at most one reading
and say nothing about trends. The alert rules are about one machine over one day, so the day is
the natural window ([decisions](decisions/), decision 006).

### 3. `lake`: raw copy

Good events, without the Kafka partition and offset, are appended to Parquet files partitioned
by dataset date (`date=2015-07-01/`). The path comes from the environment variable `LAKE_PATH`.
It is a raw copy for later batch work; nothing reads it yet.

## Watermarks and late data, in plain words

The **watermark** is the job's answer to "how long do I wait for stragglers before I close a
day?". It is the newest `event_time` seen so far, minus 2 hours. When the watermark passes the
end of a day, that day is closed, written to `agg_machine_day` and judged by the 24-hour rules.

- Readings arrive in order per machine (the Kafka key is `machine_id`), but the three
  partitions are read side by side and one 2-second batch already spans about two dataset hours,
  so a little disorder between machines is normal. Two hours covers that, while a reading held
  back much longer (the `late` fault) is treated as late.
- At `SIM_SPEED=3600`, two dataset hours are two real seconds, so a day is judged about two
  seconds after it ends: the demo alerts stay fast.
- A reading that arrives after its day was closed is **not lost**: it is still upserted into
  `live_readings` and still checked by the per-reading rules. It is only missing from that
  day's window. The warehouse check `window_does_not_match_readings` (`make quality`) shows
  exactly those days.
- Checked with the `late` fault: machine 5's readings were held back and sent together. Its
  days had 22 readings in `agg_machine_day` against 24 in `live_readings`, and `make quality`
  flagged exactly those days ([faults.md](faults.md), PR #25).

## Delivery guarantees

| Where | Guarantee | How |
|---|---|---|
| Kafka to Spark | At least once | Each query keeps its read position in its checkpoint. After a crash it re-reads from the last committed offset, so a batch can run twice. |
| Spark to Postgres | **Effectively exactly once** | Every write is an upsert on a natural key, so running a batch twice gives the same tables. |
| Spark to `sensor.dlq` and `sensor.alerts` | At least once | Written inside the batch with no deduplication; a replayed batch can publish a message twice. A consumer should deduplicate on `alert_id`. |
| Spark to the Parquet lake | Exactly once per Kafka message | Spark's file sink commits files through its `_spark_metadata` log. A message the simulator *sent* twice is still stored twice. |

The upsert keys:

| Table | Key | On conflict |
|---|---|---|
| `live_readings` | `(machine_id, event_time)` | update |
| `agg_machine_day` | `(machine_id, window_start)` | update |
| `alerts` | `alert_id` = md5 of `machine_id \| rule \| time` | do nothing |
| `rejected_events` | `(source_partition, source_offset)` | do nothing |

Each upsert call is one transaction: it commits on success and rolls back on any error.

## What happens if Spark crashes

Docker restarts the `streaming` container (`restart: unless-stopped`). Each query reads its
checkpoint, finds the last batch it finished, and continues from there. A batch that was halfway
done runs again, and the upserts make that harmless.

**Restart test** (`docker compose kill streaming`, then `docker compose up -d streaming`):

| Run | Result |
|---|---|
| Real simulator ([faults.md](faults.md)) | 60 s after the restart: 19,200 rows in `live_readings` = 19,200 distinct `(machine_id, event_time)`; every finished day holds exactly 24 readings per machine |
| Synthetic events (PR #25) | Every table and topic count was unchanged by the restart; 5 new readings sent afterwards added exactly 5 rows |
| Demo run, 11 December | `rows` = `distinct_rows` in `live_readings` after the kill and restart, both still growing |

So: **no lost rows and no duplicate rows**. Not tested: a crash in the middle of writing a
batch to Kafka, which could duplicate a `sensor.dlq` or `sensor.alerts` message (see above).

## Speed and monitoring

On a laptop with `local[2]` and a 1 GB driver, at 100 events a second, the `main` query
processes about 1.2 to 2.2 times the rows that arrive, so a 2-second batch takes about 1.5
seconds. With PR #29, Spark's own streaming metrics (input rate, processing rate, batch latency,
watermark and window state, per query) are exposed to Prometheus and shown in the Grafana
**Pipeline** dashboard; its "processing headroom" panel turns red below 1, which is when the job
would start falling behind Kafka.

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | (required) | Kafka address, `kafka:9092` inside Docker |
| `TOPIC_RAW`, `TOPIC_DLQ`, `TOPIC_ALERTS` | `sensor.raw`, `sensor.dlq`, `sensor.alerts` | Topic names |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_SSLMODE` | `postgres`, `5432`, ..., `prefer` | Database connection |
| `CHECKPOINT_PATH` | `/data/checkpoints` | One sub-folder per query: `main`, `windows`, `lake` |
| `LAKE_PATH` | `/data/lake` | Parquet lake root |
| `SPARK_MASTER` | `local[2]` | Where Spark runs ([decisions](decisions/), decision 003) |
| `CLOUD_BOOTSTRAP`, `CLOUD_TOPIC`, `CLOUD_SASL_PASSWORD` | empty | Optional: also copy clean events to Fabric Eventstream or Azure Event Hubs |

## How to run it

```bash
make up && make topics && make db-init   # Kafka, Postgres, Grafana, topics and tables
make stream                              # simulator + Spark job (Spark UI: http://localhost:4040)
make logs s=streaming                    # follow the job's log
make reset-live                          # empty the live tables, topics and checkpoints
```
