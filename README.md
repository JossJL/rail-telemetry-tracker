# UK Rail Telemetry Tracker

Real-time and historical UK rail telemetry pipeline built on the **Rail Data Marketplace (RDM)** for a live portfolio visualization. It ingests **`Darwin Real Time Train Information` (Push Port v18 XML via Confluent Cloud Kafka)** for the **Reading → London Paddington** corridor (**GWR `GW`**, including upstream origins) and **Elizabeth line (`XR`)** services up to **Farringdon (`FRNDXR` / `FDX`)** (including origins, excluding stops east of Farringdon downstream in dbt) — **architected from Day 1 to scale nationwide (`RDM_ALLOWED_TOCS=*`)** via config, data-driven corridors, and daily-partitioned storage.

> **Project Status:** RDM architecture & Sprint 1 reevaluation complete. Local PC development and validation come first; Raspberry Pi 24/7 deployment is intentionally scheduled as the final sprint. No application code or virtual environment has been created yet pending Sprint 1 kickoff.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph RDM["Rail Data Marketplace (raildata.org.uk)"]
        KAFKA["Darwin Push Port v18<br/>(Confluent Cloud Kafka · XML)"]
        SNAP["Hourly Snapshots API<br/>(HTTPS Resync)"]
        REF["Darwin _v99 Reference<br/>(TIPLOC · CRS · TOC · Reasons)"]
    end

    subgraph Pipeline["Pipeline Stack (Local PC → Raspberry Pi / Mini-PC)"]
        ING["Pluggable Python Ingestor<br/>(confluent-kafka · lxml · Pydantic v2<br/>RidRegistry · Coalescer + ChangeDetector)"]
        PG[("PostgreSQL<br/>raw.darwin_events (Daily Partitions)<br/>+ raw.service_state_current<br/>+ bronze / silver / gold + NOTIFY")]
        DAG["Dagster + dbt-postgres<br/>(User-Owned Models · Partition Mgmt<br/>Optional Parquet Cold-Archive Seam)"]
        API["FastAPI Service<br/>(Scoped SSE ?corridor=/?toc=<br/>+ Edge-Cached Snapshot & Gold REST)"]
    end

    subgraph Edge["Edge & Portfolio Frontend"]
        CF["Cloudflare Named Tunnel<br/>+ Edge Cache + WAF Rate Limit"]
        FE["Static Portfolio Frontend<br/>(Cloudflare Pages / Vercel)"]
    end

    KAFKA -->|"SASL_SSL · Manual Commit"| ING
    SNAP -.->|"Cold Start / Gap Resync"| ING
    REF -.->|"Periodic Load"| PG
    ING -->|"1 Tx: COPY + UPSERT + NOTIFY"| PG
    PG -->|"Incremental (ssd + id)"| DAG
    DAG -->|"Materialized Tables & Views"| PG
    PG -->|"LISTEN darwin_updates + SELECT"| API
    API --> CF --> FE
```

---

## Technology Stack Summary

| Layer | Choice | Purpose |
| :--- | :--- | :--- |
| **Ingestion** | Python `3.12` (`uv`), `confluent-kafka`, `certifi`, `lxml`, `httpx` *(S2)*, `pydantic` v2, `pydantic-settings`, `structlog`, `tenacity`, `prometheus-client` | RDM Kafka XML consumption, ordered JSONB contracts, config-driven TOC filtering (`GW,XR` → `*`), spam-storm coalescing, dead-lettering, snapshot resync, structured logs, metrics |
| **Database** | PostgreSQL (`psycopg[binary,pool]` v3, `alembic`) | Single DB with daily-partitioned `raw.darwin_events`, `raw.service_state_current` (`updated_seq`), `raw.ref_darwin_*`, `bronze`/`silver`/`gold`, least-privilege roles, `<200B` `NOTIFY` watermarks |
| **Data Modeling** | `dbt-core` + `dbt-postgres`, `SQLFluff` *(user-owned)* | Data-driven corridors (`seeds/ref_corridors.csv`), `(ssd, id)` incremental models, `(kafka_partition, kafka_offset)` dedup, delay percentiles (`PERCENTILE_CONT`) |
| **Orchestration** | `Dagster` + `dagster-dbt` | Asset scheduling, lineage UI, O(1) daily partition rotation (with optional Parquet cold-archive hook), active-state pruning, snapshot resync checks |
| **Serving & Edge** | `FastAPI` + `uvicorn`, Cloudflare Named Tunnel | Scoped Gold REST API (edge-cached) + scoped SSE live stream (`?corridor=`/`?toc=`, `MAX_SSE_CLIENTS=25`, 20s heartbeat, cached snapshot fallback) |
| **Quality & CI/CD** | `ruff`, `mypy`, `lxml-stubs`, `pytest`, `pre-commit`, Docker Compose, GitHub Actions + GHCR | Linting, typing, tests, local-to-Pi parity, automated `linux/arm64` builds & deployment |

---

## Planning Documents

- **[Master Implementation Plan](docs/IMPLEMENTATION_PLAN.md)** — RDM Darwin Push Port v18 decision rationale, whole-UK futureproofing seams & hardware scaling ladder, two-stage spam-storm protection, daily-partitioned PostgreSQL DDL & role matrix, full tech stack, target repo structure, 7-sprint roadmap, and environment prerequisites.
- **[Sprint 1 Plan](docs/SPRINT_1_PLAN.md)** — Detailed 2–2.5 hour plan for the pluggable local Python RDM Kafka XML ingestion worker (`confluent-kafka`, `lxml`, `RidRegistry`, `BatchCoalescer`, `ChangeDetector`, `JsonlFileSink`), review checkpoints, verification commands, and RDM operational guardrails.

---

## Ownership Model & Data Attribution

- **Ownership:** All code, tools, and architectural decisions are reviewed step-by-step. The **dbt modeling layer** (`dbt/`: Bronze, Silver, and Gold SQL models, tests, corridor seeds, and incremental logic) is **owned and implemented directly by the repository author**.
- **Data Attribution:** Powered by **National Rail / Darwin** real-time data accessed via the **Rail Data Marketplace (`raildata.org.uk`)** under applicable open data licence terms (public endpoints serve derived telemetry and aggregates, never raw unmodified feeds).
