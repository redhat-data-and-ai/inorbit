# InOrbit

[![ci](https://github.com/redhat-data-and-ai/inorbit/actions/workflows/ci.yml/badge.svg)](https://github.com/redhat-data-and-ai/inorbit/actions/workflows/ci.yml) [![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)

**Live observability for data products.** InOrbit is one Go process. It polls Airflow, Fivetran, and your warehouse checks, scores every data product in memory, and serves a dashboard, a JSON API, and Slack alerts from that one live snapshot.

- **One screen** for every data product: health, freshness, pipelines, quality, lineage, owner.
- **Real-time alerts** when a product's health drops, data goes stale, or a pipeline fails, plus a recovery message when it's fixed.
- **Config, not code.** Products are JSON. There is no built-in product list, account, or warehouse name.

📝 **Why we built it:** [Every Tool Knew. Nobody Was Told: Data Product Observability for the Data Mesh](https://rakeshsharma549067.substack.com/p/data-product-observability-data-mesh)

```mermaid
flowchart LR
  subgraph sources [Signals you already have]
    AF[Airflow]
    FT[Fivetran]
    Q[Validation + dbt tests]
    W[Lineage and history tables]
    C[JSON catalog]
  end
  subgraph inorbit [InOrbit: one process]
    S[In-memory snapshot]
    E[Health score + SLA clock]
  end
  AF --> S
  FT --> S
  Q --> S
  W --> S
  C --> S
  S --> E
  E --> UI[Dashboard]
  E --> API["/v1 API"]
  E --> SL[Slack alerts]
```

## Quick start (2 minutes, no accounts needed)

You need [Go 1.26+](https://go.dev/dl/) and `make`. Go downloads the patched toolchain pinned in `go.mod` on first run.

```bash
git clone https://github.com/redhat-data-and-ai/inorbit.git
cd inorbit
make run
```

Open **http://localhost:8080**. You'll see two sample data products:

- **alpha**: an hourly pipeline that failed and is past its SLA
- **beta**: a paused ingestion connector, so its data is going stale

Both show *Caution*: only 3 of 6 health dimensions are measured, so the score is capped at 70. Unmeasured dimensions never count as healthy.

Click a product, then **Pipeline**, **Quality**, or **Lineage**. The terminal also prints the alerts InOrbit would send, for example `ALERT open: Pipeline … → #dp-alpha`.

Demo mode makes no network calls. Run the tests with `make test`. If port 8080 is busy, use `make run ADDR=:9090`.

## What you get

| Tab | What it answers |
|---|---|
| **Health** | One 0–100 score per product. Failed checks deduct, unmeasured dimensions don't count as healthy, and SLA age counts. Includes a daily trend. |
| **Pipeline** | Every active DAG: status, SLA, last and next run, 7/30/90-day reliability, and a link to the DAG in Airflow. |
| **Quality** | Latest validation and dbt / Elementary results. |
| **Lineage** | Upstream sources and downstream consumers, with health, blast radius, and Fivetran connector state. |
| **Alerts** | Slack messages per product and audience, sent with nobody watching the dashboard. |

## Add your own product (still demo)

Edit [`configs/demo.json`](configs/demo.json), add a product, and run `make run` again:

```json
{
  "id": "payments",
  "name": "payments",
  "type": "aggregate",
  "owner_team": "fintech",
  "slack_channel": "#dp-payments"
}
```

Add matching `demo.dags` and `demo.checks` entries to simulate pipelines and test results. Times are Go durations before "now", such as `"95m"`.

## Connect your real stack

1. **Copy the two example files.** Both copies are gitignored.

   ```bash
   cp configs/live.example.json configs/live.json
   cp .env.example .env
   ```

2. **List your data products** in `configs/live.json`. DAGs attach to products automatically by tag or by name (`dbt_payments_daily` → `payments`). See [how matching works](setup/configuration.md#how-a-dag-finds-a-product).

3. **Fill in `.env`** with the credentials you have:
   - **Airflow** (required for live pipelines): `ASTRO_TOKEN`, `ASTRO_ORG_URL`, `INORBIT_ASTRO_DEPLOYMENT_ID`
   - **Snowflake** (optional, for quality, lineage, and history): `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, and more
   - **Fivetran** (optional): `FIVETRAN_API_KEY`, `FIVETRAN_API_SECRET`

4. **Run it:**

   ```bash
   make run-live
   ```

5. **Check it's live:** `curl -s localhost:8080/v1/meta` should show `"mode": "live"` and a recent `last_astro_run_poll`.

Anything you don't have, such as lineage or history tables, can be switched off with `"enabled": false`. The dashboard still works.

## Turn on Slack alerts

Each product's `slack_channel` gets alerts. Pick one delivery method in `.env`:

| Set this | What happens |
|---|---|
| `SLACK_WEBHOOK_URL` | Simplest. All alerts go to the webhook's channel, and each message names the product's channel. |
| `SLACK_BOT_TOKEN` | Each alert goes to the product's own channel. The bot needs `chat:write` and must be invited to the channel. |
| `INORBIT_PUBLIC_URL` | Optional. Adds an **Open in InOrbit** link to every alert. |

With neither token set, alerts are only printed to the log.

You get one alert when a problem starts, a reminder every 24 hours while it stays open, and a recovery message when it clears. Add extra channels, or a business-only audience, through the API:

```bash
curl -s -X POST localhost:8080/v1/subscriptions \
  -d '{"data_product_id":"payments","audience":"business","slack_channel":"#finance-data"}'
```

## Learn more

| Topic | Where |
|---|---|
| Why InOrbit exists, and the problem it solves | [Blog post](https://rakeshsharma549067.substack.com/p/data-product-observability-data-mesh) |
| Going live, matching rules, quality sources, HTTP API, poll intervals, scale, alerts | [setup/configuration.md](setup/configuration.md) |
| Warehouse table columns and health-score settings | [setup/warehouse.md](setup/warehouse.md) |
| Running in a container | [deploy/](deploy/) |
| The UI | [web/README.md](web/README.md) |

## Build a binary

```bash
make build          # writes bin/inorbit
./bin/inorbit -mode=demo -config=configs/demo.json
```

## Contributing

Issues and pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for setup and conventions. Report security issues privately, as described in [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE)
