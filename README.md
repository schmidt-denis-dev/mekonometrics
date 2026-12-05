# Mekonometrics Platform

An automated, config-driven **ELT data platform** tracking real-world rental, retail, and foreign exchange (FX) cost-of-living indices across global cities (starting with Vietnam hubs: Da Nang and Ho Chi Minh City).

Instead of relying on static crowdsourced surveys, Mekonometrics ingests live, changing market feeds into an append-only PostgreSQL raw layer and transforms them into historical, tested dimensional models.

---

## Architecture

```text
External Sources (APIs, Portals, Public Feeds)
       │
       ▼  [Layer 1: Ingestion — Python 3.12 / uv / httpx / Pydantic]
PostgreSQL: raw.<connector>  (Immutable, append-only JSONB + metadata envelope)
       │
       ▼  [Layer 2: Transformation — dbt Core (Planned)]
PostgreSQL: staging -> intermediate -> marts (Kimball fct_/dim_ + SCD Type 2 snapshots)
       │
       ▼  [Layer 3: Delivery & Observability (Planned)]
BI Dashboards (Metabase) & Automated Pipeline Alerts (Telegram)
```

### Core Design Principles
* **Config-Driven Ingestion:** Platform logic lives in reusable Python connectors (`ingestion/connectors/`), while cities, verticals, and URLs are declared in `ingestion/config/targets.yaml`. Adding a new city requires zero Python changes.
* **Contract-First Data Gatekeeping:** Pydantic models validate both target configs on startup and every `RawRecord` (UTC timestamps, non-empty `NaN`-free JSONB payloads) before hitting PostgreSQL.
* **Immutable Raw Layer:** Connectors perform zero cleaning or currency conversion—raw payloads land untouched in `raw.<connector>` so downstream SQL logic can be fixed and reprocessed without re-scraping.
* **Containerized Portability:** Stateful services run via Docker Compose (`postgres:16-alpine`), while Python environments are pinned with `uv`.

---

## Repository Structure

```text
mekonometrics/
├── docker/
│   ├── ingestion/
│   │   └── Dockerfile         # uv-based Python 3.12 ingestion image
│   └── postgres/
│       └── init.sql           # Bootstraps raw, staging, and marts schemas
├── docs/                      # Architecture notes and project documentation
├── ingestion/
│   ├── config/
│   │   └── targets.yaml       # Declarative registry of cities, verticals, and targets
│   ├── connectors/
│   │   ├── __init__.py        # Connector registry (get_connector)
│   │   ├── base.py            # Abstract BaseConnector contract
│   │   ├── fazwaz.py          # FazWaz rental listings extractor (JSON-LD + HTML)
│   │   └── fx_api.py          # Daily foreign exchange rates connector
│   ├── core/
│   │   ├── alerts.py          # Telegram pulse-check summaries & crash/0-row warnings
│   │   ├── contracts.py       # Pydantic TargetConfig & RawRecord gatekeepers
│   │   ├── http.py            # Resilient httpx client (timeouts, backoff, Retry-After)
│   │   └── loader.py          # Streaming psycopg v3 batch loader -> raw.<connector>
│   └── run.py                 # CLI entrypoint with fault isolation & dry-run support
├── src/
│   └── mekonometrics/         # Root Python package entrypoint
├── docker-compose.yml         # PostgreSQL 16, on-demand ingestion runner, optional Adminer UI
├── pyproject.toml             # Root uv environment & dependencies
├── .env.example               # Environment variable template (Postgres + Telegram)
└── README.md
```

---

## Quickstart (Local Development)

### Prerequisites
* [Docker & Docker Compose](https://docs.docker.com/get-docker/)
* [uv](https://docs.astral.sh/uv/) (Python 3.12+)

### 1. Clone & Configure Environment
```bash
git clone git@github.com:schmidt-denis-dev/mekonometrics.git
cd mekonometrics
cp .env.example .env
```
*(`.env.example` defaults PostgreSQL to host port `5433` to avoid conflicting with a local Postgres instance on `5432`, and includes optional `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` vars for pulse-check alerts.)*

### 2. Start PostgreSQL
```bash
docker compose up -d
docker compose ps   # Wait until status shows (healthy)
```
*(Optional)* Start the lightweight Adminer database UI at `http://localhost:8080`:
```bash
docker compose --profile tools up -d
```

### 3. Install Dependencies & Run Ingestion
```bash
uv sync

# Run all enabled targets
uv run python -m ingestion.run

# Useful flags for local testing
uv run python -m ingestion.run --connector fx_api --dry-run
uv run python -m ingestion.run --target vn_danang_rentals_fazwaz --no-alerts
```
Or run the containerized ingestion job:
```bash
docker compose --profile ingestion run --rm ingestion
```

---

## Roadmap

* [x] **Phase 1 — Core Ingestion & Raw Storage:** Pydantic data contracts, resilient HTTP client, streaming Postgres `JSONB` loader, Docker Compose blueprint.
* [ ] **Phase 2 — Live Data Collection:** CLI runner (`run.py`), daily FX + FazWaz rental connectors, and Telegram alerts implemented; scheduled cloud execution next.
* [ ] **Phase 3 — Warehouse Modeling (`dbt Core`):** `staging` views, `intermediate` currency/district normalization, SCD Type 2 price-drop snapshots, Kimball `marts`, and automated `schema.yml` tests.
* [ ] **Phase 4 — Delivery & DataOps:** GitHub Actions CI, Metabase dashboards, orchestration (Airflow/Dagster), and Infrastructure-as-Code (Terraform).

---

## License

MIT *(or update as preferred)*