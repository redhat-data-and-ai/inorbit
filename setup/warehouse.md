# Ingest, warehouse marts, and health score

Airflow and Fivetran are live polls. Lineage, the pipeline fill, and the overview trend are optional warehouse tables. You can point them at any database, or turn them off. Health Score v2 deductions are a `score` object in the same JSON file. Nothing here assumes a particular account, host, or product list.

## How often things are fetched

The process polls on its own. A browser refresh does not start a poll.

| Loop | Default | What it reads |
|---|---|---|
| SLA clock | 15s | In-memory only. Moves freshness and SLA as wall time passes. |
| Airflow runs | 90s | Latest DAG runs for deployments in `astro.deployments`. |
| Fivetran | 90s | Connector list. Same interval as Airflow unless you set another. |
| Airflow tags | 10 min | DAG tags (SLA, primary, custom). |
| Warehouse | 5 min | Validation, Elementary, lineage, pipeline mart, and the daily health snapshot. One interval covers all five. |

That is enough for a few hundred products. The snapshot itself stays small (tens of megabytes). The limit is poll duration:

- Airflow cost grows with deployments and matched DAGs. Four deployments are fetched at a time. If the log line is longer than the interval, raise the interval so polls do not pile up.
- Fivetran is one pass over destinations and connections. It does not grow with warehouse size.
- Validation and Elementary read only the latest run, a few columns, for each product that has those tables enabled. Missing tables are skipped. Do not poll faster than your tests actually land. Five minutes is the default because a shorter interval repeats the same watermark.
- Lineage, pipeline, and the health snapshot are one query each per poll, not one query per product.

`GET /v1/meta` shows the intervals in use and when each poll last finished.

## Change the interval

Flags and environment variables do the same thing. A flag wins when you pass it. `0` is rejected for every interval except Fivetran, where `0` means "use the Airflow run interval".

```bash
# slower warehouse poll, faster Airflow
export INORBIT_QUALITY_SECONDS=600
export INORBIT_ASTRO_RUN_SECONDS=60
export INORBIT_FIVETRAN_SECONDS=300
make run-live
```

Or without env vars:

```bash
go run ./cmd/inorbit -mode=live -config=configs/live.json \
  -astro-run-seconds=60 \
  -fivetran-seconds=300 \
  -astro-tag-seconds=600 \
  -quality-seconds=600 \
  -clock-seconds=15
```

| Env | Flag | Default |
|---|---|---|
| `INORBIT_CLOCK_SECONDS` | `-clock-seconds` | 15 |
| `INORBIT_ASTRO_RUN_SECONDS` | `-astro-run-seconds` | 90 |
| `INORBIT_FIVETRAN_SECONDS` | `-fivetran-seconds` | 0 (follow Airflow) |
| `INORBIT_ASTRO_TAG_SECONDS` | `-astro-tag-seconds` | 600 |
| `INORBIT_QUALITY_SECONDS` | `-quality-seconds` | 300 |

Put the env vars in `.env` (gitignored) or in the deployment secret. Restart the process after a change.

## Warehouse tables you do not have to have

Live mode runs with Airflow and Fivetran alone. The three marts below are off when you set `"enabled": false`. The dashboard still shows live pipelines. The lineage tab and the history trend stay empty until you load those tables.

Defaults, if you omit the block, are database `INORBIT_DB`, schema `MARTS`, and the table names below. Replace them with yours. Names are not hard-coded in Go.

```json
"lineage": { "enabled": false, "database": "ANALYTICS", "schema": "MARTS", "table": "DP_LINEAGE" },
"pipeline": { "enabled": false, "database": "ANALYTICS", "schema": "MARTS", "table": "PIPELINE_STATUS" },
"health_snapshot": { "enabled": false, "database": "ANALYTICS", "schema": "MARTS", "table": "HEALTH_SCORE_SNAPSHOT" }
```

One row is matched to a catalog product when `data_product_id` or `data_product_name` equals the product id or name in `data_products` (case-insensitive).

### Lineage — `DP_LINEAGE`

One row per product. This fills the Lineage tab. It is not a live Airflow or Fivetran poll.

| Column | Required | Meaning |
|---|---|---|
| `data_product_id` or `data_product_name` | one of them | Matches the catalog id |
| `upstream_sources` | no | JSON array of nodes |
| `downstream_consumers` | no | JSON array of nodes |
| `upstream_count` | no | Falls back to the array length |
| `direct_downstream_count` | no | Falls back to the array length |
| `direct_dp_consumer_count` | no | Downstream nodes that are data products |
| `service_account_count` | no | |
| `consumer_group_count` | no | |
| `blast_radius_count` | no | Shown on the product |
| `blast_radius_score` | no | Free text, for example `HIGH IMPACT` |
| `status` | no | `TRUSTED`, `CAUTION`, `AT_RISK` |
| `health_score` | no | Number |
| `computed_at` | no | When the row was built |

Each node in the JSON arrays:

```json
{"name": "orders", "type": "data_product", "status": "TRUSTED", "health_score": 92}
```

`type` is yours. `fivetran_db`, `snowpipe_db`, and `external_table` are recognized labels. For a source-aligned product, live Fivetran connections replace generic `fivetran_db` chips. Other node types are shown as stored. Optional node fields: `schema`, `connector_service`, `connector_type`, `connection_count`, `paused_count`, `group_name`, `dashboard_url`.

### Pipeline mart — `PIPELINE_STATUS`

One row per DAG. Live Airflow wins when the same `dag_id` was returned by a configured deployment. This table fills DAGs those deployments do not return, and it is what the process refreshes from Airflow once `dag_next_expected_at` is in the past.

| Column | Required | Meaning |
|---|---|---|
| `dag_id` | yes | |
| `data_product_id` or `data_product_name` | one of them | |
| `dag_status` | no | `SUCCESS`, `FAILED`, `RUNNING`, `QUEUED` |
| `dag_started_at`, `dag_completed_at` | no | Timestamps |
| `dag_duration_seconds` | no | |
| `external_run_id` | no | Airflow run id |
| `astro_deployment_name` | no | Label in the UI |
| `astro_url` | no | HTTPS link. When the next run is due, InOrbit reads the latest run from the deployment in this URL |
| `is_primary_dag` | no | |
| `dag_is_paused`, `dag_is_custom` | no | Custom DAGs stay visible and are not scored |
| `dag_expected_interval_mins` | no | |
| `dag_sla_minutes` | no | Duration threshold |
| `dag_frequency_display` | no | For example `Every 2hr` |
| `dag_next_expected_at` | no | |
| `dag_last_successful_run_at` | no | |
| `trigger_type`, `pipeline_type`, `error_message` | no | |
| `dag_runs_7d`, `dag_reliability_7d` | no | Same pair for `_30d` and `_90d` |
| `dag_reliability_status_7d` | no | Same for `_30d` and `_90d` |

### Daily trend — `HEALTH_SCORE_SNAPSHOT`

One row per product per day. The overview chart is this history. Today's point is replaced by the live score when live checks exist.

| Column | Required | Meaning |
|---|---|---|
| `data_product_id` or `data_product_name` | one of them | |
| `snapshot_date` | yes | Also accepted: `snapshotted_at`, `computed_at` |
| `health_score` | yes | Also accepted: `consolidated_score` |
| `status` | no | Otherwise derived from the score |
| `total_checks`, `failed_checks` | no | |
| `freshness_score`, `accuracy_score`, `consistency_score`, `completeness_score`, `validity_score`, `uniqueness_score` | no | |
| `measured_dimension_count` | no | |

### Validation and Elementary

These are per product, not one shared mart. Set them under `data_products[].quality`. Skip a product with `"enabled": false`.

Validation reads the latest `run_id` from `{database}.{schema}.{table}` (default schema `QUALITY`, table `VALIDATION_RESULT`). Elementary reads the latest invocation from `{database}.DBTLOGS.ELEMENTARY_TEST_RESULTS`. A dimension is taken from the results table, from `dbt_tests` in that same schema (`quality_dimension`, `dimension`, or `meta`), or from the test name. Columns that are not there are skipped. Query text is never selected.

Useful validation columns: `run_id`, `run_time` (or `executed_at`), `status`, `name`, `description`, `severity`, `tags`, `dimension`, `element`, `is_cde`, `table_name`.

## Health score

Only a **failed** check deducts. A pass deducts 0. Unknown dimensions weigh 0 and do not count as measured.

```
deduction = points(severity) × blast-radius × cde × time-decay
dimension score = max(0, 100 − sum of deductions in that dimension)
health = weighted average of measured dimensions, then a coverage cap
```

Default points: critical 10, high 6, medium 3, low 0. Default weights: freshness 25, accuracy 25, consistency 20, completeness 15, validity 10, uniqueness 5. A critical data element multiplies by 1.5. Time decay raises the multiplier after the failure has lasted past `time_decay_*_hours` (critical 1h, high 8h, medium 24h) and again past twice that. Trusted is 80 and above. Caution is 60 and above. Below that is at risk.

Coverage: 2 or fewer measured dimensions cap the score at 55. 3 cap it at 70. No freshness dimension caps it at 60. A perfect 100 is not capped.

Put overrides in the catalog JSON. Omitted fields keep these defaults. Set a decay multiplier to `1` to turn that step off.

```json
"score": {
  "trusted_threshold": 85,
  "caution_threshold": 70,
  "weight_freshness": 40,
  "weight_accuracy": 20,
  "points_critical": 8,
  "points_high": 4,
  "points_medium": 2,
  "points_low": 0,
  "cde_multiplier": 1,
  "time_decay_critical_hours": 2,
  "decay_critical": 1.25,
  "decay_critical_2x": 1.5,
  "coverage_cap_low": 60,
  "coverage_cap_low_dimensions": 2
}
```

The same object works in `configs/demo.json` and `configs/live.json`. Restart after editing it. `configs/live.example.json` lists the default points, weights, and thresholds.
