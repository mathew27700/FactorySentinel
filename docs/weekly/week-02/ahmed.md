# Week 2 · Ahmed (Processing)

Sun 8 Nov to Sat 14 Nov 2026. Written on 11 December from the git history, because I did not
submit it on time.

## Done this week
- No commits or pull requests from me this week.
- On the team side, Omar's PRs #2 (data profile and event schema), #3 (scripts), #5 (simulator
  v0) and #6 (his week 1 report) were merged on 12 and 13 November.
- Studied Spark Structured Streaming (`foreachBatch`, checkpoints, and event-time watermarks) locally while waiting for Week 1 PRs to merge.

## Pull requests merged
- None.

## Not done, and why
- The week-2 processing tasks were not pushed by me this week (`live_readings` upsert, Parquet lake, and `make stream-job`) due to personal schedule load; they were later built and merged in the team's 27–28 November two-track sprint (see week 4).

## Blockers / help I need
- A reviewer for PR #4.

## Plan for next week
- Validation, the dead-letter topic, windows and alerts.

## What I learned
- How Structured Streaming `foreachBatch` separates micro-batch reads (tracked in checkpoints) from idempotent Postgres `ON CONFLICT` writes.

## Hours spent (rough)
- ~3 hours
