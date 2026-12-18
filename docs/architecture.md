# Architecture

## Goal

Turn public Ethereum blockchain tables into decision-ready datasets that a BI or risk team can use for stablecoin monitoring, reporting, and AI-assisted analysis.

## End-to-end flow

```mermaid
flowchart TB
  subgraph ingest [1 · Ingest]
    Pub["bigquery-public-data<br/>goog_blockchain_ethereum_mainnet_us"]
    Seed["seeds/monitored_assets.csv<br/>real USDC · USDT · DAI metadata"]
  end

  subgraph transform [2 · Transform dbt]
    Src["sources.yml"]
    Stg["staging/*<br/>normalize addresses, timestamps, lookback"]
    Mart["marts/*<br/>facts + wallet dimension"]
  end

  subgraph consume [3 · Consume]
    Dash["streamlit_app.py<br/>Overview · Assets · Wallets · Ops Brief"]
    Exp["scripts/run_bigquery_exports.py → CSV"]
    LLM["scripts/build_llm_brief.py → Markdown + JSON"]
  end

  Pub --> Src
  Seed --> Stg
  Src --> Stg --> Mart
  Mart --> Dash
  Mart --> Exp --> LLM
```

1. Public on-chain data is available in BigQuery via Google Cloud public datasets.
2. `dbt` cleans and reshapes raw structures into analytics-friendly staging views and marts.
3. Streamlit reads marts live (or via CSV exports). Export + brief scripts support offline sharing and LLM context packs.

## Layering

### Sources

| Source | Role |
| --- | --- |
| `blocks` | Daily block counts and base-fee context |
| `transactions` | Network activity and sender/receiver counts |
| `receipts` | Gas used, effective gas price, success status |
| `token_transfers` | ERC-20 transfer events for monitored contracts |
| `accounts` | Contract vs EOA flag for wallet monitoring |
| `monitored_assets` seed | Real issuer / symbol / decimals / contract address |

### Staging

Staging standardizes addresses (lowercase), timestamps/dates, numeric casts, and applies a configurable `lookback_days` filter (default 30) so rebuilds stay cost-aware.

### Marts

| Model | Business question |
| --- | --- |
| `fct_daily_network_activity` | How healthy / busy was Ethereum today? |
| `fct_stablecoin_daily_flows` | Per asset: volume, mint, burn, net issuance, active wallets |
| `fct_stablecoin_network_share` | What share of network txs involved tracked stablecoins? |
| `dim_stablecoin_wallet_activity` | Which wallets show notable inflow / outflow / net flow? |

## Design choices

- **Warehouse-first:** SQL models are the source of truth; Python supports ops, not ad-hoc notebooks as the product.
- **Real contracts only:** the seed holds public contract metadata; no fabricated transfer events live in git.
- **Lookback var:** `lookback_days` keeps iterative `dbt run` affordable while still producing recent monitoring windows.
- **Dual serving paths:** live BigQuery for demos with credentials; CSV artifacts for portable reviews.

## Natural extensions (not in scope of this repo)

Labeled wallet reference tables, scheduled dbt jobs, Looker Studio / Metabase boards, and anomaly scoring on top of the existing marts.
