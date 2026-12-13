# Week 1 · Ahmed (Processing)

Sun 1 Nov to Sat 7 Nov 2026. Written on 11 December from the git history and my notes, because
I did not submit it on time.

## Done this week
- Finished the setup from section 3 of the guide: WSL 2 with Ubuntu, Docker Desktop, Python 3.11
  virtual environment with `make test` passing, and Java 17 for Spark. `docker compose up -d kafka
  postgres` showed both containers healthy (screenshots below).
- Reviewed Omar's schema PR #2: agreed on UTC timestamps, the `source` field and the field names
  for `error` and `failure` events, and asked how a 1-minute event-time window works on hourly
  data, where it holds at most one reading per machine. That question later led to the daily
  windows (decision 006).
- Reviewed PR #3 (`create_topics.sh`, `download_data.sh`), with one non-blocking note: the
  download is skipped when only the telemetry file exists.
- Wrote the Spark `StructType` for event schema v1 in `streaming/schemas/sensor_event.py`, with 3
  unit tests that run without Java (PR #4). Every field is nullable, so a missing field becomes
  `null` and validation can send the event to the dead-letter topic instead of failing the parse.
- Tested Omar's simulator `build_event` output from PR #5 against a local schema-checker script (`check_events.py`) on sample good and malformed JSONL events.

## Pull requests merged
- None. PR #4 was opened on 7 November at 20:36, after the deadline, and was not reviewed.

## Not done, and why
- `streaming/jobs/hello_stream.py` was not committed in time, so the live container check (printing Omar's parsed events inside Spark) slipped past the Saturday deadline after spending most of the week on WSL/Docker/Java setup and schema review.

## Blockers / help I need
- A reviewer for PR #4.

## Plan for next week
- Read `sensor.raw` in the Spark container and print the parsed events.
- Write parsed rows to `live_readings` with `foreachBatch`, safe to repeat, with a checkpoint.

## What I learned
- How a Spark `StructType` describes JSON, and why nullable fields let validation explain a bad
  event instead of crashing on it.
- Why keying Kafka messages by `machine_id` keeps one machine's events in order.

## Hours spent (rough)
- ~8 hours

## Screenshots

Kafka and Postgres healthy, then Java 17 installed:

![docker compose ps](ahmed-compose-ps.jpeg)

![java -version](ahmed-java-version.jpeg)
