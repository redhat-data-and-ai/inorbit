# Contributing to InOrbit

Thanks for helping. Bug reports, docs fixes, new ingest sources, and new alert channels are all welcome.

## Get set up

You need [Go 1.26+](https://go.dev/dl/) and `make`. Go downloads the toolchain pinned in `go.mod` on first run.

```bash
git clone https://github.com/redhat-data-and-ai/inorbit.git
cd inorbit
make test   # all packages
make run    # demo at http://localhost:8080, no accounts needed
```

Demo mode makes no network calls, so you can work on the UI, scoring, and alerts without Airflow or a warehouse. Edit `configs/demo.json` to simulate a failure.

## Where things live

| Package | What it does |
|---|---|
| `cmd/inorbit` | Flags, poll loops, wiring |
| `internal/ingest/*` | One package per source: Airflow, Fivetran, warehouse quality, lineage, health history |
| `internal/store` | The in-memory snapshot |
| `internal/engine` | Recomputes snapshots on each clock tick |
| `internal/score` | Health Score v2 |
| `internal/alert` | Incidents and delivery (log, Slack) |
| `internal/api` | The `/v1` JSON API |
| `web/` | The dashboard. Edit here; `make` copies it into `internal/web/embed/dist`. |

The loop is **ingest → snapshot → evaluate → serve**. A new source is a new `internal/ingest` package that writes to the store. A new alert channel implements the `alert.Notifier` interface.

## Making a change

1. Open an issue first for anything larger than a small fix, so we can agree on the approach.
2. Keep each commit to one change, with a message like `feat: send alerts to Teams.` or `fix: keep paused DAGs that have SLA tags.`
3. Add or update tests. `make test` and `go vet ./...` must pass. CI also checks `gofmt` and runs `govulncheck`.
4. If you change the UI in `web/`, run `make test` so the embedded copy stays in sync.
5. Update the README or `setup/` docs when behavior or configuration changes.
6. Never commit credentials. `.env` and `configs/live.json` are gitignored for that reason.

## Reporting bugs

Use the bug report template. Include the InOrbit commit, how you ran it (`make run`, `make run-live`, or container), and the relevant log lines. Redact tokens, account names, and hostnames before posting.

## Security issues

Don't open a public issue. See [SECURITY.md](SECURITY.md).

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE).
