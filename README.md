# Stablecoin Intelligence Warehouse

**Analytics engineering portfolio project** — model real Ethereum stablecoin activity in BigQuery with `dbt`, then serve decision-ready marts through a Streamlit dashboard and an AI-ready ops brief.

Built by [Yao Théodore Dorvi (Thedy09)](https://github.com/Thedy09) as a client-shaped BI deliverable for Data Scientist / AI Engineer portfolios: warehouse-first modeling, not notebook exploration.

## Problem

Stablecoin desks and on-chain risk teams need recurring answers that raw chain explorers do not give cleanly:

- How much USDC / USDT / DAI volume moved today?
- Which asset drove the change, and was it mint, burn, or transfer flow?
- What share of Ethereum transaction activity came from tracked stablecoins?
- Which wallets show unusual net flow or concentration and deserve analyst review?

## Approach

1. **Ingest** public Ethereum tables from Google Cloud Blockchain Analytics (no synthetic events in the repo).
2. **Model** with layered `dbt` (sources → staging → marts) and a small seed of real contract metadata.
3. **Serve** interactive reporting in Streamlit (live BigQuery or CSV fallback).
4. **Package** an ops brief + JSON context pack for AI-assisted triage.

## Outcomes (what reviewers can inspect)

| Deliverable | Location |
| --- | --- |
| Daily network activity mart | [`models/marts/fct_daily_network_activity.sql`](models/marts/fct_daily_network_activity.sql) |
| Per-asset flows, mint, burn, issuance | [`models/marts/fct_stablecoin_daily_flows.sql`](models/marts/fct_stablecoin_daily_flows.sql) |
| Stablecoin share of network txs | [`models/marts/fct_stablecoin_network_share.sql`](models/marts/fct_stablecoin_network_share.sql) |
| Wallet inflow / outflow / net flow | [`models/marts/dim_stablecoin_wallet_activity.sql`](models/marts/dim_stablecoin_wallet_activity.sql) |
| Interactive dashboard | [`streamlit_app.py`](streamlit_app.py) |
| Export + LLM brief scripts | [`scripts/`](scripts/) |

Tracked assets (real contracts only): USDC, USDT, DAI — see [`seeds/monitored_assets.csv`](seeds/monitored_assets.csv).

## Stack

BigQuery · dbt · Python · Streamlit · Plotly · GitHub Actions

## Architecture

```mermaid
flowchart LR
  subgraph sources [Sources]
    BQ["BigQuery public Ethereum<br/>blocks · txs · receipts · transfers · accounts"]
    Seed["Seed: monitored_assets.csv<br/>USDC · USDT · DAI"]
  end

  subgraph dbt [dbt warehouse]
    Stg["Staging views<br/>typed · lowercased · lookback filter"]
    Marts["Marts<br/>network · flows · share · wallets"]
  end

  subgraph serve [Reporting]
    App["Streamlit dashboard"]
    Brief["Ops brief + LLM JSON context"]
  end

  BQ --> Stg
  Seed --> Stg
  Stg --> Marts
  Marts --> App
  Marts --> Brief
```

More detail: [`docs/architecture.md`](docs/architecture.md).

## Dashboard

[`streamlit_app.py`](streamlit_app.py) prefers **live BigQuery** reads from the sidebar.

Capabilities once connected:

- Date range, asset (USDC / USDT / DAI), and wallet segment filters (EOA vs contract)
- Overview KPIs and trends (network activity, stablecoin share, volume)
- Asset deep-dive (transfers, mint vs burn vs net issuance)
- Top-wallet ranking by net flow, inflow, outflow, or transaction count
- Auto-generated ops brief + downloadable Markdown / JSON context

### Demo preview (empty state — before GCP connection)

![Dashboard empty state](docs/images/dashboard-empty-state.png)

The screenshot shows the intentional empty / connect state. It does **not** invent live warehouse results. After `dbt` models exist in your dataset, use **Mode = BigQuery** in the sidebar and click **Load from BigQuery**.

## Repository structure

```text
.
├── models/                 # dbt sources, staging, marts, schema tests
├── seeds/                  # Real stablecoin contract metadata
├── queries/                # Export + ad-hoc BigQuery SQL
├── scripts/                # Exports, LLM brief, repo validation
├── docs/                   # Architecture + demo images
├── .github/workflows/      # CI scaffold validation
├── streamlit_app.py        # Interactive reporting layer
├── dbt_project.yml
├── profiles.example.yml
└── requirements.txt
```

## Local setup

**Prerequisites:** Python 3.11+, a GCP project with BigQuery access to the public Ethereum dataset, and Application Default Credentials or a service-account key path.

1. Create an environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

2. Copy [`profiles.example.yml`](profiles.example.yml) to `~/.dbt/profiles.yml` and set your GCP project / dataset / keyfile.

3. Export runtime variables (or copy [`.env.example`](.env.example)):

```bash
export GCP_PROJECT_ID=your-gcp-project
export BIGQUERY_DATASET=onchain_intelligence
export BIGQUERY_LOCATION=US
export GOOGLE_APPLICATION_CREDENTIALS=/absolute/path/to/service-account.json
```

4. Build warehouse models:

```bash
dbt seed
dbt run --vars '{"lookback_days": 30}'
dbt test
```

5. Launch the dashboard:

```bash
streamlit run streamlit_app.py
```

In the sidebar: leave **Mode = BigQuery**, enter project and dataset, then **Load from BigQuery**.

Or use `make install`, `make dbt-build`, `make dashboard`, `make validate`.

## Optional export workflow

For local CSV artifacts or a portable analyst brief:

```bash
python3 scripts/run_bigquery_exports.py \
  --project "$GCP_PROJECT_ID" \
  --dataset "$BIGQUERY_DATASET" \
  --output-dir artifacts

python3 scripts/build_llm_brief.py \
  --input-dir artifacts \
  --output-dir artifacts
```

## Publish safely

Do **not** commit credentials or private project dumps:

- `service-account.json` / any keyfile
- `~/.dbt/profiles.yml`
- `.env` / `.streamlit/secrets.toml`
- generated `artifacts/*` with private project data

Use [`.env.example`](.env.example) and [`profiles.example.yml`](profiles.example.yml) instead.

## Verification without live BigQuery

If GCP credentials are unavailable, you can still validate locally:

```bash
python3 scripts/validate_repo.py
python3 -m compileall scripts streamlit_app.py
```

CI runs the same checks on every push/PR (see [`.github/workflows/ci.yml`](.github/workflows/ci.yml)). Full `dbt run` and live dashboard loads require a configured GCP project.

## Source references

- [Google Cloud Blockchain Analytics — Ethereum](https://docs.cloud.google.com/blockchain-analytics/docs/dataset-ethereum)
- [dbt BigQuery setup](https://docs.getdbt.com/docs/local/connect-data-platform/bigquery-setup)
- [Circle USDC contract addresses](https://developers.circle.com/stablecoins/usdc-contract-addresses)
- [Tether supported protocols](https://tether.to/en/supported-protocols/)

## License

MIT. See [`LICENSE`](LICENSE).
