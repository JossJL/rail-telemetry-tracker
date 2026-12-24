# UK Rail Telemetry Pipeline — Master Implementation Plan

## 1. Overview & Corridor Scope

### Goal
Build a reliable, production-style UK rail telemetry pipeline powering a **public portfolio visualization** (no Home Assistant integration). The pipeline serves both:
- **Live telemetry (<1 second pipeline latency):** Current train movements and corridor status.
- **Descriptive historical analytics:** Schedule adherence, delay distributions (p50/p90/p95), and route reliability over time.

### Exact Train Scope
- **Great Western Railway (GWR, TOC `EF`):** All trains running between **Reading and London Paddington**, **including their full origin stations** and upstream journey context (e.g., Swansea, Bristol, Penzance, Oxford, etc.).
- **Elizabeth line (TOC `XR`):** All trains operating up to **Farringdon**, **including their full origin stations**. Stops **east of Farringdon** are excluded downstream in dbt Silver/Gold modeling.

### Why Full TOC Ingestion (`EF` + `XR`) Is Required
Network Rail's **TRUST** movement messages (`0003`) contain only the train's *current* `loc_stanox`—they **do not** include the service's origin or destination station. Origin metadata (`tp_origin_stanox` / `sched_origin_stanox`) arrives earlier in **`0001` (Train Activation)** messages when a service starts.

Ingesting the complete `EF` and `XR` topics (rather than filtering by station STANOX at ingestion) keeps volume lightweight while preserving every `0001` Activation and upstream stop so dbt has full visibility for:
- Accurate origin station attribution.
- Upstream delay propagation into Reading and central London.
- Flexible filtering in Silver/Gold without losing historical data.

> [!IMPORTANT]
> **Day-1 Verification Item (Elizabeth Line Core Tunnel):**
> The Elizabeth line Central Operating Section (Paddington low-level → Bond Street → Tottenham Court Road → **Farringdon**) uses TfL's CBTC signalling rather than conventional Network Rail signalling. During **Sprint 1 Checkpoint 4**, we will verify live whether Farringdon Elizabeth line movements appear directly in the Network Rail TRUST feed. If they do not, we will document whether a lightweight supplement from TfL's free Unified API is needed for the tunnel section.

---

## 2. End-to-End Architecture & Data Flow

The pipeline uses a lightweight **Speed + Batch (Hot + Warm)** architecture inside a single PostgreSQL instance, avoiding heavy enterprise brokers while remaining scalable nationwide.

```mermaid
flowchart LR
    STOMP["Network Rail STOMP<br/>(EF + XR Topics)"] -->|"TLS Frames<br/>(JSON Arrays)"| ING["Python Ingestion Worker<br/>(Pydantic v2 + Dead-Letter)"]
    ING -->|"psycopg v3 COPY<br/>(250–500ms batches)"| RAW[("PostgreSQL<br/>raw schema")]
    RAW -.->|"NOTIFY new_movements"| API["FastAPI Serving Layer<br/>(SSE + Read-Only REST)"]

    subgraph Warm["Warm Analytical Path (5–15 min)"]
        DAG["Dagster + dagster-dbt"]
        DBT["dbt-postgres (User-Owned)<br/>Bronze → Silver → Gold + CORPUS Seed"]
        ANA[("PostgreSQL<br/>bronze / silver / gold")]
    end

    RAW -->|"Incremental SQL"| DBT
    DAG -->|"Schedules & Lineage"| DBT
    DBT --> ANA
    ANA -->|"SELECT only (api_reader)"| API

    subgraph Edge["Edge & Home Network Protection"]
        CF["Cloudflare Named Tunnel<br/>Edge Cache + Free WAF Rate Limit"]
        FE["Static Portfolio Frontend<br/>(Cloudflare Pages / Vercel)"]
    end

    API -->|"SSE (max 25 clients) +<br/>Edge-Cached Snapshot & Gold JSON"| CF
    CF --> FE
```

### Hot Path (<1s Live Updates)
1. `stomp.py` receives JSON array frames from Network Rail and pushes individual events to an in-memory queue.
2. The writer flushes validated batches into `raw.train_movements` every **250–500ms** using `psycopg` v3 and immediately executes Postgres `NOTIFY new_movements`.
3. FastAPI maintains a single `LISTEN new_movements` connection, fetches newly committed rows (`WHERE id > :last_id`), updates an in-memory corridor state snapshot, and fans out deltas to connected browsers via **Server-Sent Events (`GET /v1/stream`)** — zero polling and <1s latency.

### Warm Analytical Path (5–15 min Schedule)
1. **Dagster** (`dagster-dbt`) orchestrates **`dbt-postgres`** models every 5–15 minutes (providing lineage UI, retry handling, and asset health checks).
2. Your dbt project incrementally transforms `raw.train_movements` (joined with CORPUS station reference seeds) through `bronze`, `silver`, and `gold` schemas in PostgreSQL.
3. Heavy historical queries (delay percentiles via `PERCENTILE_CONT`, schedule adherence by hour/TOC/station) run against pre-aggregated `gold` tables.

### Home Network Protection Strategy
Because the serving stack will eventually live on a Raspberry Pi on a home broadband connection, load is strictly capped at three layers:
1. **Static Frontend Offloaded:** HTML/JS/CSS/assets live on **Cloudflare Pages** or **Vercel** (zero static bytes leave the home network).
2. **Cloudflare Edge Caching & Free WAF:**
   - Gold analytics endpoints return `Cache-Control: public, s-maxage=60` (or `s-maxage=300` for daily/weekly charts), collapsing traffic spikes to ~1 origin request/minute.
   - A Cloudflare Free WAF rate-limiting rule (e.g., max 30 requests / 10 seconds per IP) blocks scrapers before reaching the tunnel.
   - Avoid temporary `trycloudflare.com` quick tunnels in production; use a **Cloudflare Named Tunnel** on a custom domain.
3. **FastAPI SSE Cap + Graceful Snapshot Fallback:**
   - FastAPI enforces **`MAX_SSE_CLIENTS = 25`**.
   - Emit an SSE heartbeat comment (`: ping\n\n`) every **20 seconds** (with `Cache-Control: no-cache`) to prevent Cloudflare's **~100-second idle `524` timeout**.
   - When all 25 SSE slots are full, additional viewers fall back seamlessly to polling `GET /v1/live/snapshot` every 5 seconds, cached at Cloudflare's edge (`Cache-Control: public, s-maxage=5`).
   - Frontend uses the browser `visibilitychange` API to pause SSE streams on hidden tabs so idle tabs don't consume slots.
4. **Optional OS/Router Safety Ceiling:** Router QoS rule or Linux `tc` egress cap (e.g., 1–2 Mbps max upload) on the Pi guarantees the project can never affect home internet usage.

*Result:* Even under heavy portfolio traffic spikes, worst-case home upload remains **< 100 KB/s** (~0.8 Mbps).

---

## 3. PostgreSQL Database Architecture & Data Contract

### Schema Layout & Least-Privilege Roles
A single PostgreSQL instance separates pipeline concerns using schemas and strict roles:

| Schema | Owner / Writer | Reader(s) | Purpose |
| :--- | :--- | :--- | :--- |
| `raw` | `ingest_writer` (`INSERT` only on event tables) | `dbt_runner`, `api_reader` (live tail only if needed) | Immutable landing zone for validated events and dead letters |
| `bronze` | `dbt_runner` | `dbt_runner` | Typed & parsed raw views/tables (user-owned dbt) |
| `silver` | `dbt_runner` | `dbt_runner` | Deduplicated movements enriched with origins & CORPUS names (user-owned dbt) |
| `gold` | `dbt_runner` | `api_reader` (`SELECT` only) | Analytics-ready delay distributions, adherence & reliability marts (user-owned dbt) |

### Alembic-Managed `raw` DDL Contract
To guarantee a stable interface for your dbt models, Alembic manages the `raw` schema with the following core tables:

```sql
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE raw.train_movements (
    id              BIGSERIAL    PRIMARY KEY,
    ingested_at_utc TIMESTAMPTZ  NOT NULL,
    msg_type        TEXT         NOT NULL,  -- '0001' Activation, '0002' Cancellation, '0003' Movement, etc.
    msg_queue_ts    BIGINT,                 -- header.msg_queue_timestamp (epoch ms)
    toc_id          TEXT,                   -- body.toc_id (nullable on certain msg types)
    train_id        TEXT,                   -- body.train_id
    loc_stanox      TEXT,                   -- body.loc_stanox (for corridor indexing)
    payload         JSONB        NOT NULL   -- full validated event JSON envelope
);

CREATE INDEX idx_raw_movements_ingested_at ON raw.train_movements (ingested_at_utc);
CREATE INDEX idx_raw_movements_train_id    ON raw.train_movements (train_id, id);
CREATE INDEX idx_raw_movements_toc_type    ON raw.train_movements (toc_id, msg_type);

CREATE TABLE raw.dead_letter_events (
    id              BIGSERIAL    PRIMARY KEY,
    ingested_at_utc TIMESTAMPTZ  NOT NULL,
    source_topic    TEXT,
    error_reason    TEXT         NOT NULL,
    raw_payload     TEXT         NOT NULL
);
```

### Reference Data (CORPUS)
TRUST identifies stations with numeric **STANOX** codes rather than human names. We will include a reference mapping (**CORPUS**: `STANOX` ↔ `TIPLOC` ↔ `CRS` ↔ station name) loaded either as a `dbt` seed or into `raw.ref_corpus` so your Silver layer can cleanly map codes like `74211` / `RDG` → `Reading` and `74001` / `PAD` → `London Paddington`.

### Retention & Nationwide Scaling Path
- **Retention:** Prune `raw.train_movements` rows older than **14–30 days** (via scheduled Dagster maintenance op) once safely materialized in Silver/Gold, keeping Pi storage flat.
- **Scaling Nationwide:** Because all layers use standard PostgreSQL schemas, `psycopg` v3 `COPY`, and incremental dbt models, scaling to `TRAIN_MVT_ALL_TOC` later only requires adding **native PostgreSQL range partitioning by date** (or enabling the **TimescaleDB** extension for hypertables, compression, and automated retention policies).

---

## 4. Full Technology Stack & Rationale

| Tool | Layer | Rationale |
| :--- | :--- | :--- |
| **Python `3.12` (pinned via `uv`)** | Runtime & Packaging | System Python is `3.14.3`, which risks wheel/compatibility issues with `dbt-core` and `dagster`. Pinning `3.12` via `.python-version` and `uv` ensures deterministic builds and fast lockfile installs (`uv.lock`). |
| **`stomp.py`** | Ingestion | Mature STOMP 1.1/1.2 client battle-tested with Network Rail's Apache ActiveMQ broker (SSL/TLS, heartbeats, multi-topic subscribe). |
| **`pydantic` v2 + `pydantic-settings`** | Contracts & Config | Validates incoming TRUST JSON envelopes at ingestion (routing bad frames to `raw.dead_letter_events`) and enforces fail-fast typed `.env` configuration. |
| **`structlog`** | Observability | Emits machine-parseable JSON logs with bound context (`train_id`, `toc_id`, `batch_size`, `latency_ms`). |
| **`tenacity`** | Resilience | Declarative exponential backoff + jitter for STOMP and Postgres reconnects (replacing fragile hand-rolled retry loops). |
| **`prometheus-client`** | Metrics | Exposes `/metrics` with counters/histograms (`events_ingested_total`, `dead_letter_events_total`, `stomp_reconnects_total`, `db_batch_write_seconds`). |
| **`psycopg[binary,pool]` (v3)** | Postgres Driver | Modern successor to `psycopg2`; supports pooling, async APIs for FastAPI `LISTEN/NOTIFY`, and binary `COPY` for fast batch writes. |
| **`alembic`** | Migrations | Industry-standard versioned schema migrations for PostgreSQL roles, schemas, tables, and indexes. |
| **`ruff`** | Lint & Format | Fast all-in-one replacement for `black`, `flake8`, `isort`, and `pyupgrade`. |
| **`mypy`** | Static Typing | Catches type errors in CI and locally before runtime. |
| **`pytest`** | Testing | Standard concise test framework with fixtures for recorded STOMP JSONL frames. |
| **`pre-commit`** | Git Hooks | Runs `ruff`, `mypy`, and `SQLFluff` automatically before each commit. |
| **`dbt-core` + `dbt-postgres`** | Modeling (User-Owned) | Official dbt adapter with full analytical SQL (`PERCENTILE_CONT`, `DATE_TRUNC`, `JSONB`, window functions). |
| **`sqlfluff` + `sqlfluff-templater-dbt`** | SQL Linting | Enforces consistent dbt SQL style locally and in CI. |
| **`dagster` + `dagster-dbt`** | Orchestration | Lightweight asset-based orchestrator with dbt lineage UI, retries, and maintenance jobs. |
| **`fastapi` + `uvicorn`** | Serving API | Async-first framework ideal for SSE fan-out, OpenAPI docs, and low overhead. |
| **Docker Compose** | Environments | Identical local-PC and Raspberry Pi runtime (`docker-compose.yml` + `docker-compose.prod.yml`). |
| **GitHub Actions + GHCR** | CI/CD | Automated lint/test/SQL check + multi-arch (`linux/arm64`) image builds off the Pi. |
| **Cloudflare Named Tunnel** | Ingress & Edge | Zero open router ports, edge caching, free WAF rate limiting, TLS termination. |

### Intentionally Skipped Tools (Design Decision)
- **Apache Kafka / Redpanda, Apache Spark, Apache Airflow:** Massive RAM/CPU overhead and operational complexity for a 2-TOC feed (~10–50 events/sec) targeting a Raspberry Pi. Our decoupled `raw` schema contract leaves a clean seam to introduce a message broker or distributed compute only if scaling to the entire UK rail network ever justifies it.

---

## 5. Target Repository Structure

```text
rail-telemetry-tracker/
├── .github/
│   └── workflows/               # CI (ruff, mypy, pytest, sqlfluff, dbt parse) & CD (GHCR + Pi deploy)
├── docs/
│   ├── IMPLEMENTATION_PLAN.md   # This master plan
│   └── SPRINT_1_PLAN.md         # Detailed Sprint 1 execution plan
├── ingestion/                   # Python STOMP consumer, Pydantic contracts, recorder, replay CLI
│   ├── src/rail_ingest/
│   ├── tests/
│   │   └── fixtures/            # Recorded sample JSONL frames (safe small fixtures committed)
│   ├── pyproject.toml
│   └── Dockerfile
├── migrations/                  # Alembic migrations for raw/bronze/silver/gold schemas & roles
├── dbt/                         # USER-OWNED: dbt_project.yml, profiles.yml, seeds/, models/{bronze,silver,gold}
├── orchestration/               # Dagster project (dagster-dbt assets, retention schedules, checks)
├── api/                         # FastAPI read-only Gold REST API + SSE live stream (LISTEN/NOTIFY)
├── docker-compose.yml           # Local PC stack (Postgres, ingestor, Dagster, API)
├── docker-compose.prod.yml      # Raspberry Pi overrides (cloudflared, log rotation, mem limits)
├── .pre-commit-config.yaml
├── .python-version              # Pinned to 3.12
├── .env.example                 # Template only — never commit real .env credentials
├── .gitignore
└── README.md
```

---

## 6. Seven-Sprint Roadmap (PC-First, Raspberry Pi Last)

Each sprint is scoped to ~2 hours with an explicit **review gate** before proceeding to the next.

| Sprint | Focus | Key Deliverables | Review Gate |
| :--- | :--- | :--- | :--- |
| **Sprint 1** | Python Ingestion Worker (Local PC) | `uv` project (Python `3.12`), `stomp.py` client (`EF` + `XR`), Pydantic v2 validation & dead-lettering, `tenacity` backoff, watchdog, `structlog`, `prometheus-client`, JSONL recorder, Farringdon TRUST check | Review code, lint/type/unit tests, live smoke test output & captured JSONL fixture |
| **Sprint 2** | PostgreSQL, Alembic & Replay CLI | Local Postgres (Docker), Alembic initial migration (`raw`, `bronze`, `silver`, `gold` + roles), `psycopg` v3 pooled batch writer + `LISTEN/NOTIFY`, offline JSONL replay CLI (enables offline dev without conflicting with Network Rail's 1-connection rule) | Review schema DDL, migration upgrade/downgrade, batch latency & `NOTIFY` firing |
| **Sprint 3** | Local Docker Compose & CI Foundation | Dockerfiles, `docker-compose.yml`, container healthchecks, `pre-commit` hooks, GitHub Actions CI skeleton (`ruff`, `mypy`, `pytest`) | Verify full local stack via `docker compose up` & CI checks |
| **Sprints 4–5** | Data Modeling & Orchestration *(User-Owned dbt)* | Wire `dbt-postgres` profile, `SQLFluff` config, and CORPUS seed; **you design & build all Bronze, Silver, and Gold models, tests, and incremental strategies**; add Dagster (`dagster-dbt`) asset orchestration + retention job | Optional SQL/dbt review on request; verify Dagster lineage graph & incremental runs |
| **Sprint 6** | FastAPI Serving & Portfolio Integration | Async FastAPI service reading `gold` (`api_reader`), `LISTEN/NOTIFY` SSE `/v1/stream` with 20s heartbeat, `MAX_SSE_CLIENTS=25` cap + cached `/v1/live/snapshot` fallback, `/v1/status` freshness endpoint, local visualization client verification | Review API contracts, SSE load/fallback behavior & caching headers |
| **Sprint 7** | CI/CD, Raspberry Pi & Cloudflare *(Final)* | Multi-arch `linux/arm64` Docker Buildx → GHCR, GitHub Actions deploy (self-hosted Pi runner or SSH over Tailscale), `docker-compose.prod.yml` (memory limits + log rotation), Cloudflare Named Tunnel, edge caching & WAF rate limit rule | End-to-end 24/7 Pi verification, failover/reconnect test & public endpoint check |

---

## 7. Prerequisites & Local Environment Notes

Checked on the current Windows workspace:
- **Ready:** `git 2.52.0` (global `user.name` and `user.email` configured) and `uv 0.11.16`.
- **Python Version Note:** System Python is `3.14.3`. Because `dbt-core` and `dagster` lag behind brand-new Python releases, we will pin **`3.12`** via `.python-version` so `uv` manages the compatible interpreter cleanly.
- **Needed for Sprint 1 Checkpoint 4 (Live Smoke Test):** Valid **Network Rail Open Data** portal credentials (`username` and `password`).
- **Needed before Sprint 2 / Sprint 3:** **Docker Desktop for Windows** (currently not installed / not on `PATH`), used to run local PostgreSQL and Docker Compose parity before deploying to the Raspberry Pi.
- **Needed before Sprint 7 (Final):** Raspberry Pi running 64-bit OS (`arm64`, recommended ≥4 GB RAM for Postgres + Dagster) and a custom domain on Cloudflare (Free plan) for the Named Tunnel.
