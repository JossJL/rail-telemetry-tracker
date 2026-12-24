# UK Rail Telemetry Tracker

Real-time and historical UK rail telemetry pipeline built for a live portfolio visualization. The pipeline ingests Network Rail TRUST train movements for the **Reading → London Paddington** corridor (GWR, including origin stations and upstream journeys) and **Elizabeth line** services up to **Farringdon** (including origins, excluding stops east of Farringdon).

> **Project Status:** Pre-Sprint 1 planning complete. Local PC development and validation come first; Raspberry Pi 24/7 deployment is intentionally scheduled as the final sprint. No application code or virtual environment has been created yet pending plan review.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph External["External Data"]
        STOMP["Network Rail STOMP<br/>(ActiveMQ TLS/1.1+)"]
        REF["CORPUS Reference Data<br/>(STANOX / TIPLOC / CRS)"]
    end

    subgraph Pipeline["Pipeline Stack (Local PC → Raspberry Pi)"]
        ING["Python Ingestor<br/>(stomp.py · Pydantic v2 · psycopg v3<br/>structlog · tenacity · prometheus-client)"]
        PG[("PostgreSQL<br/>Schemas: raw · bronze · silver · gold<br/>+ LISTEN / NOTIFY")]
        DAG["Dagster + dbt-postgres<br/>(User-Owned Bronze/Silver/Gold)"]
        API["FastAPI Service<br/>(SSE Live Stream + Gold REST API)"]
    end

    subgraph Edge["Edge & Portfolio Frontend"]
        CF["Cloudflare Named Tunnel<br/>+ Edge Cache + WAF Rate Limit"]
        FE["Static Portfolio Frontend<br/>(Cloudflare Pages / Vercel)"]
    end

    STOMP -->|"EF + XR TOC Topics"| ING
    REF -.->|"dbt Seed / Lookup"| DAG
    ING -->|"Batched COPY + NOTIFY"| PG
    PG -->|"SQL + Incremental Models"| DAG
    DAG -->|"Materialized Tables & Views"| PG
    PG -->|"LISTEN/NOTIFY + SELECT"| API
    API --> CF --> FE
```

---

## Technology Stack Summary

| Layer | Choice | Purpose |
| :--- | :--- | :--- |
| **Ingestion** | Python `3.12` (`uv`), `stomp.py`, `pydantic` v2, `pydantic-settings`, `structlog`, `tenacity`, `prometheus-client` | STOMP consumption, data contracts, dead-lettering, resilient reconnects, structured logs, metrics |
| **Database** | PostgreSQL (`psycopg` v3 + `psycopg-pool`, `alembic`) | Single DB with `raw` / `bronze` / `silver` / `gold` schemas, least-privilege roles, `LISTEN/NOTIFY`, future partitioning/TimescaleDB path |
| **Data Modeling** | `dbt-core` + `dbt-postgres`, `SQLFluff` (user-owned) | Incremental Bronze/Silver/Gold models, delay percentiles (`PERCENTILE_CONT`), live SQL views |
| **Orchestration** | `Dagster` + `dagster-dbt` | Asset-based scheduling, lineage UI, data quality checks |
| **Serving & Edge** | `FastAPI` + `uvicorn`, Cloudflare Named Tunnel | Read-only Gold REST API (edge-cached) + SSE live stream capped at `MAX_SSE_CLIENTS=25` with cached snapshot fallback |
| **Quality & CI/CD** | `ruff`, `mypy`, `pytest`, `pre-commit`, Docker Compose, GitHub Actions + GHCR | Linting, typing, tests, local-to-Pi parity, automated ARM64 builds & deployment |

---

## Planning Documents

- **[Master Implementation Plan](docs/IMPLEMENTATION_PLAN.md)** — Full architecture, hot/warm path design, home network protection, PostgreSQL schemas & data contracts, full tech stack rationale, target repo layout, 7-sprint roadmap, and environment prerequisites.
- **[Sprint 1 Plan](docs/SPRINT_1_PLAN.md)** — Detailed 2-hour implementation plan for the local Python STOMP ingestion worker, review checkpoints, verification commands, and operational guardrails.

---

## Ownership Model

All code, tools, and architectural decisions are reviewed step-by-step. The **dbt modeling layer** (`dbt/`: Bronze, Silver, and Gold SQL models, tests, and incremental logic) is **owned and implemented directly by the repository author**.
