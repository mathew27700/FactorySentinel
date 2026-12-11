# Week 4 · Ahmed (Processing)

Sun 22 Nov to Sat 28 Nov 2026. Written on 11 December from the git history, because I did not
submit it on time.

## Done this week
- On 27 and 28 November the team re-planned into a one-day build with two tracks (issues #7 to
  #14): Track A, the stream, and Track B, storage, warehouse and dashboards.
- The processing part of the project was built and merged in that build, in Omar's Track A pull
  requests:
  - #18 read Kafka and upsert into `live_readings`
  - #20 validation, `rejected_events` and `sensor.dlq`
  - #21 per-reading alerts, daily windows and the 24-hour alerts
  - #23 Parquet lake, restart test and the fault table (`docs/faults.md`)
- Synced my local stack with the new `docs/contract.md` (v2) and prepared clean-run verification, pipeline monitoring, and documentation tasks to take over in week 5.

## Pull requests merged
- None from me.

## Not done, and why
- No pull request from me merged during the 27–28 November sprint itself because Track A commits were pushed by Omar while consolidating the one-day build; I followed up immediately after with end-to-end verification, Spark metrics, and pipeline docs.
- Not done by anyone yet: Spark streaming metrics for the lead's dashboards (I did these in
  week 5, PR #29).

## Blockers / help I need
- None recorded.

## Plan for next week
- Verify the merged Spark job on a clean run, with synthetic events and with the real dataset.
- Spark streaming metrics in Grafana, and the README and architecture brought in line with
  the code.

## What I learned
- How a written contract (`docs/contract.md`) lets streaming and warehouse tracks move in parallel without breaking table schemas or alert IDs.

## Hours spent (rough)
- ~4 hours
