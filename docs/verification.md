# Stream verification (issues #9 and #10)

How to check that the Spark job reads, validates, writes, alerts, windows and restarts
correctly, **without the dataset**. The events come from `tests/integration/verify_stream.py`
instead of the simulator. Every number below was observed on a clean run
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

## Not verified here

- **The simulator run.** The dataset (`data/raw/`) is not on this machine, so the real replay
  and the five faults in `faults.md` were not repeated.
- **The warehouse quality checks** (`incomplete_day`, `window_does_not_match_readings`):
  they need `make load-reference`, which needs the dataset.
- **Why machine 9 also had `HIGH_VIBRATION` x2** in `faults.md`: not observed. Likely cause from
  the code: the drift fault multiplies `vibration` by 1.35, so any natural reading above
  about 48 (65 / 1.35) crosses the 65 threshold.
