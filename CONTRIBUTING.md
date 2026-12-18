# Contributing

Thanks for helping with FactorySentinel. The short version: every change goes through a pull request.

## Workflow

1. Pick or open an issue (use the templates in `.github/ISSUE_TEMPLATE/`).
2. Branch from an up-to-date `main`: `type/issue-number-short-description`, for example `feat/12-anomaly-detection`.
   Types: `feat`, `fix`, `chore`, `docs`, `test`, `refactor`.
3. Make small commits in the form `type(area): message`, for example `feat(streaming): add 1-minute windowed averages`.
   Areas: `simulator`, `streaming`, `warehouse`, `airflow`, `monitoring`, `devops`, `docs`, `console`.
4. Before opening the pull request: rebase on `origin/main`, then run `make lint` and `make test`
   (`pip install -r requirements-dev.txt` first).
5. Open the pull request with `Closes #N` in the description. Keep it to one issue, ideally under about 400 changed lines.
6. `main` is protected: it needs one approval and a green CI run, and is merged with **squash**.

## Rules of the house

- [`docs/contract.md`](docs/contract.md) is the source of truth for topics, validation and alert rules, tables, ports and
  environment variables. Do not change a name, type, column or threshold there without agreeing it with the team first.
- Every write to Postgres must be safe to repeat (`INSERT ... ON CONFLICT`).
- Pin Docker image versions to exact tags, never `latest`. Any change to `docker-compose.yml` must still pass `docker compose config -q`.
- Never commit `.env`, data, checkpoints or Parquet files. Only `.env.example` is committed.
- Python targets 3.11, line length 100.

## Running the project

See [Quick start](README.md#quick-start) in the README.
