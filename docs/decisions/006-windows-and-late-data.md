# Decision 006: Daily windows and a 2-hour watermark

**Date:** 2026-12-11
**Status:** Proposed. Written from the code on `main`; Omar should confirm the reasons.
**Decision:** The 24-hour rules run on one window per machine and dataset day, with a watermark
of 2 hours. A window is written once, in append mode, when the watermark passes the end of the day.
Events that arrive later than that stay in `live_readings` but are not added to the window.

## What the repo shows
- `streaming/jobs/job.py`: `withWatermark("event_ts", "2 hours")`, then
  `groupBy(window("event_ts", "1 day"), "machine_id")` with output mode `append`.
- `docs/contract.md` section 4: the day rules look at the 24-hour average and judge only days
  with at least 20 readings.
- `docs/faults.md`: with the `late` fault, a day had 22 readings in `agg_machine_day` and 24 in
  `live_readings`. The quality check `window_does_not_match_readings` is built to flag this.

## Why
The alert rules are about the average of one machine over one day, so a day is the natural
window. Append mode writes each day once, finished, instead of rewriting a partial day.

Why 2 hours specifically: readings arrive in order per machine (keyed by `machine_id`), but
Spark reads the 3 partitions in parallel and at `SIM_SPEED=3600` one 2-second micro-batch
already spans about 2 dataset hours, so a 1–2 hour spread across partitions is normal. A
2-hour watermark absorbs that normal cross-partition jitter while delaying finished-day
alerts by only ~2 real seconds, whereas multi-hour `late` faults still miss the window and
get caught by `window_does_not_match_readings`. (Omar: please adjust if you had a different
number in mind.)

## Consequences
- A day appears in `agg_machine_day` only after the watermark passes it. At `SIM_SPEED=3600` two
  dataset hours are two real seconds, so the 24-hour alerts arrive about 2 seconds after a day ends.
- A late event is never lost, but the daily average ignores it. `make quality` shows how many
  machine-days are affected.
- A longer watermark would catch later events and keep each day's state in memory longer.
  Rebuilding windows from `live_readings` in a batch job was not tried.
