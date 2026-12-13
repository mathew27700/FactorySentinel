# Validation rules

Owner: Ahmed (Processing). These are the checks the Spark job runs on every message it reads
from `sensor.raw`. The rules themselves are fixed in [contract.md](contract.md), section 3; this
page explains them, gives the exact reason text each one produces, and says where they live in
the code. If this page and the contract ever disagree, the contract wins.

## Where the rules run

| Piece | File |
|---|---|
| The rules, in plain Python | `streaming/jobs/validate.py`, function `reject_reason(raw)` |
| Used by Spark | `streaming/jobs/job.py`, as the UDF `reason_udf`, once per micro-batch |
| Unit tests | `tests/unit/test_validate.py` |

`reject_reason` takes the raw text of one Kafka message and returns `None` when the event is
valid, or a short reason when it is not. The rules are checked **in order** and the **first
rule that fails** gives the reason, so every rejected event has exactly one reason.

The rules are plain Python and not Spark expressions on purpose: they can be unit-tested
without Java or a Spark session, and a broken message (not even JSON) is handled the same way as
a message with a bad value.

## The rules, in order

| # | Rule | Reason text stored |
|---|---|---|
| 1 | The message is a JSON object | `not valid JSON` |
| 2a | Every schema field is present and not `null` | `missing required field: <field>` |
| 2b | Every field has the right type (see the table below) | `wrong type for field: <field>` |
| 3 | `event_type` is `reading` | `unsupported event_type: <value>` |
| 4 | `machine_id` is between 1 and 100 | `machine_id not allowed: <value>` |
| 5a | `event_time` and `ingest_time` can be parsed as ISO-8601 timestamps | `event_time or ingest_time cannot be parsed` |
| 5b | `event_time` is not more than 10 minutes after `ingest_time` | `event_time is later than ingest_time` |
| 6 | Each sensor is inside its possible range (see below) | `<sensor> out of range: <value>` |
| 7 | `source` is `dataset` or `injected` | `source not allowed: <value>` |

### Required fields and types

| Field | Type |
|---|---|
| `event_id`, `event_type`, `event_time`, `ingest_time`, `source` | string |
| `machine_id`, `schema_version` | integer |
| `volt`, `rotate`, `pressure`, `vibration` | number (integer or decimal) |

A JSON `true` or `false` is rejected for a numeric field, even though Python treats `bool` as
a kind of `int`. Timestamps without a timezone are read as UTC, the same as the rest of the
pipeline.

### Sensor ranges

Two different ranges matter, and they do different jobs:

| Sensor | Possible range: outside means **reject** | Dataset min to max (2015) | Alert threshold: crossing means **alert** |
|---|---|---|---|
| `volt` | 0 to 500 | 97.33 to 255.12 | above 240 |
| `rotate` | 0 to 1000 | 138.43 to 695.02 | below 210 |
| `pressure` | 0 to 300 | 51.24 to 185.95 | above 150 |
| `vibration` | 0 to 150 | 14.88 to 76.79 | above 65 |

- The **possible range** is wide on purpose. A value outside it cannot be a real reading (a
  sensor that reports 600 volts or negative pressure is broken), so the event is rejected.
- A value that is possible but unusual is **not** a validation error: it is exactly what the
  pipeline is built to notice. It passes validation and may raise an alert
  ([contract.md](contract.md), section 4). Dataset min and max come from
  [data-profile.md](data-profile.md).

### Lateness

Two different limits, often confused:

| Limit | Value | What happens |
|---|---|---|
| Event from the future | `event_time` more than 10 minutes after `ingest_time` | Rejected (rule 5b). The 10 minutes allow for clocks that disagree slightly. |
| Event that arrives late | `event_time` older than the watermark of the daily windows (2 hours behind the newest event seen) | **Not rejected.** The reading is still stored in `live_readings` and can still raise a per-reading alert, but it is not added to its day in `agg_machine_day`. See [processing.md](processing.md). |

Because the stream replays 2015 data, `event_time` (2015) is always far *earlier* than
`ingest_time` (now). Rule 5b only catches events that claim to come from the future.

## What happens to a rejected event

1. One row in `rejected_events`: Kafka partition, offset, reason and the original text. The
   primary key is `(source_partition, source_offset)`, so a replayed batch cannot store the same
   message twice.
2. One message on the Kafka topic `sensor.dlq`:
   `{"reason": "...", "raw": "<original text>", "rejected_at": "<UTC>"}`.
3. Nothing else. A rejected event never reaches `live_readings`, the windows, the alerts or the
   Parquet lake, and it **never stops the job**.

## How the rules were checked

- `tests/unit/test_validate.py`: a good event passes, every rule produces its own reason, every
  event the simulator builds passes, and every fault type does what it says.
- On a running stack, 8 hand-made bad messages (one per rule) all landed in `rejected_events`
  and `sensor.dlq` with the reasons above, and none reached `live_readings` (PR #25,
  `docs/verification.md`).
- With the real simulator, the `malformed` fault produced `not valid JSON`,
  `wrong type for field: volt` and `missing required field: event_id` while the job stayed up
  ([faults.md](faults.md)).
