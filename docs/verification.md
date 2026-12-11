# Stream verification (issues #9 and #10)

How to check that the Spark job reads, validates, writes, alerts, windows and restarts
correctly, **without the dataset**. The events come from `tests/integration/verify_stream.py`
instead of the simulator. Every number up to "Real run with the dataset" was observed on a clean run
(`make reset-live`, then the streaming service started, then the phases in this order).

```bash
make up && make topics && make db-init
docker compose up -d streaming          # wait about 60 s for the first batch
python tests/integration/verify_stream.py A
```

Check the tables with `scripts/psql.sh -c "..."`. Kafka counts come from
`kafka-get-offsets.sh` inside the `kafka` container.

## Results

| Phase | What is sent | Expected | Observed |
|---|---|---|---|
| **A** | 120 normal readings (machines 1-5, one day), 4 readings that each break one alert rule (machines 11-14), 24 readings of machine 21 with day average volt 190, 10 readings of machine 22 with volt 195, 8 invalid messages | `live_readings` 158 (120 + 4 + 24 + 10), `rejected_events` 8, 4 per-reading alerts, `agg_machine_day` 0 (no day is finished yet) | `live_readings` 158, `rejected_events` 8, `alerts` 4, `agg_machine_day` 0 |
| **DUPS** | 10 readings with the same `(machine_id, event_time)` as phase A | no new rows | `live_readings` still 158, 0 duplicate keys |
| **B** | one reading at `2015-07-02 03:00` | the watermark (2 hours behind) passes the end of 2015-07-01, so that day closes for every machine that had readings, and day alerts are judged | `agg_machine_day` 11 rows (machines 1-5, 11-14, 21, 22), `alerts` 5 |
| **C** | 5 new readings of machine 41, after a restart | exactly 5 new rows | `live_readings` 164, 0 duplicate keys |

### Validation and the dead-letter queue (#9)

All 8 invalid messages stopped at validation, none reached `live_readings`, and the job stayed up.
`rejected_events.reason` for each, and the same 8 messages are on `sensor.dlq`:

| Broken rule | Reason stored |
|---|---|
| not JSON | `not valid JSON` |
| `volt` missing | `missing required field: volt` |
| `event_type` is `error` | `unsupported event_type: error` |
| `machine_id` 101 | `machine_id not allowed: 101` |
| `event_time` is `not-a-date` | `event_time or ingest_time cannot be parsed` |
| `volt` 600 | `volt out of range: 600.0` |
| `source` is `weird` | `source not allowed: weird` |
| `event_time` in 2027 | `event_time is later than ingest_time` |

A `sensor.dlq` message looks like this (the original text is kept in `raw`):

```json
{"reason":"not valid JSON","raw":"hello this is not json","rejected_at":"2026-12-03T22:13:34Z"}
```

### Alerts (#10)

| Machine | Rule | Scope | Severity |
|---|---|---|---|
| 11 | `HIGH_VOLT` | reading | warning |
| 12 | `LOW_ROTATION` | reading | warning |
| 13 | `HIGH_PRESSURE` | reading | warning |
| 14 | `HIGH_VIBRATION` | reading | warning |
| 21 | `VOLT_HIGH_24H` | day | critical |

Machine 22 had a day average of 195 but only 10 readings, so it correctly raised no day alert
(a day needs at least 20 readings). `sensor.alerts` holds the same 5 messages.

### Kafka counts after phase B

`sensor.raw` 177 (166 + 10 + 1), `sensor.dlq` 8, `sensor.alerts` 5.

### Parquet lake (#10)

About 70 s after phase B: 169 rows, 169 distinct `event_id`, partitions `date=2015-07-01` and
`date=2015-07-02`. 169 is every valid event sent, including the 10 resent ones (new `event_id`s):
the file sink does not remove duplicates, as `faults.md` already notes. The 8 invalid events
are not in the lake.

### Restart (#9)

`docker compose kill streaming`, then `docker compose up -d streaming`, 90 s later:

| | Before | After |
|---|---|---|
| `live_readings` / `rejected_events` / `alerts` / `agg_machine_day` | 159 / 8 / 5 / 11 | 159 / 8 / 5 / 11 |
| `sensor.dlq` / `sensor.alerts` messages | 8 / 5 | 8 / 5 |

Nothing was replayed twice. Phase C then added exactly 5 rows (164).

## Real run with the dataset

The same stack with the real simulator: `make load-reference`, `make reset-live`, `make stream`.
`make load-reference` loaded 876,100 telemetry rows, 18,100 history machine-days (2015-01-01 to
2015-06-30) and 761 failures. Then the five faults of `faults.md` were injected at once with
`scripts/inject_fault.py`, and the tables were read 95 s later.

| Fault | Observed |
|---|---|
| spike (machine 7, 20 s) | `HIGH_VIBRATION` x15 and `HIGH_VOLT` x14 (warning) for machine 7 |
| drift (machine 9, 60 s) | `VIBRATION_HIGH_24H` x2 (critical) for machine 9 |
| malformed (machine 3, 20 s) | `rejected_events` 18: 9 `not valid JSON`, 5 `wrong type for field: volt`, 4 `missing required field: event_id`. The job stayed up. Machine 3, day 2015-07-02, holds 6 readings |
| late (machine 5, 60 s) | day 2015-07-02: 6 in the window table, 24 in `live_readings`. Day 2015-07-04: 15 and 24 |
| duplicate (machine 11, 20 s) | 138 rows = 138 distinct `event_time` |

Whole run: `live_readings` 12,082 rows = 12,082 distinct `(machine_id, event_time)`. The
`sensor.dlq` messages keep the original text in `raw`, so a malformed event can be inspected.

### Warehouse quality checks (`make quality`)

| Check | Result | Why |
|---|---|---|
| `incomplete_day` | FAIL, 3 rows | machine 3 on 2015-07-02 (malformed fault) and machine 5 on 2015-07-02 and 2015-07-04 (late fault) |
| `window_does_not_match_readings` | FAIL, 2 rows | machine 5 on 2015-07-02 and 2015-07-04 (late fault) |
| `duplicate_event_id`, `fact_without_dimension`, `stream_is_stale`, `unknown_machine`, `values_out_of_range` | PASS | |

The two failures are exactly the injected faults and nothing else.

### `HIGH_VIBRATION` x2 for machine 9 in `faults.md`

No reading of machine 9 in the whole dataset has a natural `vibration` above 65 (171 such
readings exist, on 56 other machines). So those two alerts can only come from the drift fault,
which multiplies `vibration` by 1.35: a natural reading above about 48 crosses 65. This run did
not repeat them: its 58 drifted readings peaked at 64.6, just under the threshold, because the
fault landed on other days.

## Not covered

- The Airflow DAG (B6): `make quality` was run by hand, not from Airflow.
