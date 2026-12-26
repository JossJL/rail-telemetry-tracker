# UK Rail Telemetry Pipeline — Master Implementation Plan

## 1. Overview, Corridor Scope & Whole-UK Futureproofing

### Goal
Build a reliable, production-style UK rail telemetry pipeline powered by the **Rail Data Marketplace (RDM)** (`raildata.org.uk`), serving a **public portfolio visualization** (no Home Assistant integration). The pipeline delivers both:
- **Live telemetry (<1 second pipeline latency):** Current train movements, forecasts, platform changes, cancellations, and corridor status.
- **Descriptive historical analytics:** Schedule adherence, delay distributions (p50/p90/p95), cancellation causes, and route reliability over time.

### Initial Corridor Scope (Config-Driven)
- **Great Western Railway (TOC `GW`):** All trains running between **Reading (`RDG`) and London Paddington (`PAD`)**, including their full origin stations and upstream journey context (e.g., Swansea, Bristol, Penzance, Oxford).
- **Elizabeth line (TOC `XR`):** All trains operating up to **Farringdon (`FRNDXR` / `FDX`)**, including their full origin stations. Stops **east of `FRNDXR`** are excluded downstream in dbt Silver/Gold modeling.

### Whole-UK Futureproofing Principle
Because RDM Kafka delivers the **entire GB rail network** on a single topic, the pipeline is designed to scale from 2 TOCs to **all ~30 GB TOCs (~25k–30k trains/day, ~150–400+ msg/s peak)** without re-architecture or premature heavy infrastructure on a PC or Raspberry Pi:
- **Scope lives in config, not code:** Ingestion filters via `RDM_ALLOWED_TOCS=GW,XR` today and expands to `RDM_ALLOWED_TOCS=*` (nationwide) later with zero code changes.
- **Corridors live in data, not table names:** Corridor definitions live downstream in `dbt/seeds/ref_corridors.csv` (`corridor_id`, `toc_code`, `tiploc`, `stop_order`, `is_core`), so adding ECML, WCML, or a national view is a seed/config update.
- **Partitioned from Day 1:** `raw.darwin_events` uses native PostgreSQL daily range partitioning in Alembic Migration 001, eliminating painful table rewrites later.
- **Bounded memory & spam-storm protection:** Active `rid` state uses TTL eviction and two-stage coalescing/deduplication to withstand CIS "platform-flip spam storms" (seen on `XR` and Greater Anglia emitting 30,000+ updates/day for a single service).

### Why RDM Darwin Push Port v18 (XML Topic)
| Option Evaluated | Decision | Rationale |
| :--- | :--- | :--- |
| **RDM `Darwin Real Time Train Information` (Push Port v18, Confluent Cloud Kafka, XML topic)** + **Hourly Snapshots API** + **`_v99` Reference File** | **Selected (Primary)** | Replaces legacy NRDP (sign-ups closed; early-2027 shutdown) and NROD (1,000-user cap). Single-partition Kafka topic (since Apr 2026) fixes cross-partition out-of-order updates. Adds live forecasts/ETAs, platforms, short terminations, and plain-English delay/cancellation reasons alongside actuals. Hourly Snapshots API (Jun 2026) provides clean cold-start/gap resync over HTTPS with zero cloud bucket setup on a Pi. |
| **RDM Darwin JSON / Avro topics** | Rejected | Documented bug in RDM's JSON topic loses calling-point ordering inside schedule elements (and inner-layer schemas are incomplete); the Avro topic wraps raw JSON in JMS. Consuming the **XML topic** (RSPS5051 XSD) via `lxml` and normalizing to ordered JSONB guarantees correctness. |
| **Legacy NROD ActiveMQ STOMP (`TRAIN_MVT_*`)** | Replaced | Legacy STOMP platform caps public registration at 1,000 accounts, requires brittle single-connection ActiveMQ handling, lacks passenger ETAs/platforms/delay reasons, and uses STANOX codes rather than TIPLOC/CRS directly. |
| **RDM `NWR LINX EI` (Kafka, OGL v3.0)** | Deferred / Optional | Network Rail's Oct 2026 TRUST-equivalent XML feed (TIPLOC-native). Useful later if pure operational actuals are ever wanted alongside Darwin, but still early/bedding-in with thinner docs and quirks (e.g., `99xx` RU codes). |
| **RDM `Historical Service Performance (HSP)` / `LDBWS` REST APIs** | Rejected | HSP suffers frequent `500 RouteFailed`, `504` timeouts on `RDG↔PAD`, and `429` rate limits; LDBWS is polling-only and loses upstream journey context. |

> [!IMPORTANT]
> **Elizabeth Line Central Operating Section (Day-1 Verification Item):**
> Unlike Network Rail's legacy TRUST feed (which often lacked signalling data inside the TfL-signalled CBTC tunnel), **Darwin Push Port v18 natively carries the Elizabeth line Central Operating Section** (`PADTLL` Paddington low-level → `BONDST` Bond Street → `TOTCTRD` Tottenham Court Road → `FRNDXR` Farringdon). This removes the need for a TfL Unified API fallback; **Sprint 1 Checkpoint 4** verifies live `FRNDXR` arrival/departure/forecast messages directly on the RDM XML stream.

### RDM Operational Constraints to Design Around
1. **Single consumer group per subscription:** RDM issues only one consumer group per product subscription, so a local PC and Raspberry Pi cannot consume the live Kafka feed concurrently. The **JSONL recorder + Sprint 2 offline `replay_cli`** remains essential for safe development.
2. **All-UK stream & `rid → toc` enrichment:** RDM Kafka has no per-TOC topics, and Darwin `TS` (Train Status) updates contain `rid`/`uid`/`ssd` without `toc`. The ingestor maintains a bounded, Postgres-backed **`RidRegistry`** hydrated from live `schedule` messages and the Hourly Snapshots API to filter to `RDM_ALLOWED_TOCS` before persistence.
3. **ACL provisioning & sequence gaps:** Newly activated RDM Kafka subscriptions occasionally hit `TOPIC_AUTHORIZATION_FAILED` (checked immediately at startup via `list_topics()`). Late-2026 community reports also noted intermittent overnight `PushPortSequence` gaps (~02:40 UTC), which we track with `rail_sequence_gaps_total` and heal via the Hourly Snapshots API.

---

## 2. End-to-End Architecture & Data Flow

The pipeline uses a **Speed + Batch (Hot + Warm)** architecture inside a single PostgreSQL instance, keeping local/Pi operations lean while exposing clean scaling seams for nationwide traffic.

```mermaid
flowchart LR
    subgraph RDM["Rail Data Marketplace (raildata.org.uk)"]
        KAFKA["Darwin Real Time Train Info<br/>(Confluent Cloud Kafka · XML Topic)"]
        SNAP["Darwin Hourly Snapshots API<br/>(HTTPS Resync)"]
        REF["Darwin _v99 Reference File<br/>(TIPLOC · CRS · TOC · Reasons)"]
    end

    subgraph Ingest["Python Ingestion Worker (confluent-kafka · lxml · Pydantic v2)"]
        SRC["EventSource<br/>(Kafka / Replay / Snapshot)"]
        PARSE["DarwinXmlParser<br/>(Ordered JSONB + Dead-Letter)"]
        FILT["ScopeFilter + RidRegistry<br/>(GW,XR now → * nationwide)"]
        COAL["BatchCoalescer + ChangeDetector<br/>(250–500ms · Spam Protection)"]
        SINK["EventSink<br/>(JSONL in S1 · PostgresCopy in S2)"]
        SRC --> PARSE --> FILT --> COAL --> SINK
    end

    subgraph PG["PostgreSQL (Single Instance · Least-Privilege Roles)"]
        RAW_EV[("raw.darwin_events<br/>(Daily Range Partitions)")]
        RAW_ST[("raw.service_state_current<br/>(1 Row / Active RID)")]
        RAW_REF[("raw.ref_darwin_*<br/>+ raw.dead_letter_events")]
        ANA[("bronze / silver / gold<br/>(User-Owned dbt)")]
    end

    subgraph Warm["Warm Path & Maintenance (Dagster)"]
        DAG["Dagster + dagster-dbt<br/>(5–15 min dbt · Partition Mgmt<br/>Hourly Snapshot Sync · Parquet Seam)"]
    end

    subgraph Serve["Scoped Serving & Edge"]
        API["FastAPI (api_reader)<br/>Scoped SSE (?corridor=/?toc=)<br/>+ /v1/live/snapshot + Gold REST"]
        CF["Cloudflare Named Tunnel<br/>Edge Cache + Free WAF"]
        FE["Static Portfolio Frontend<br/>(Cloudflare Pages / Vercel)"]
    end

    KAFKA -->|"SASL_SSL · Manual Offset Commit"| SRC
    SNAP -.->|"Cold Start / Gap Resync"| SRC
    REF -.->|"Periodic Load / dbt Seed"| RAW_REF

    SINK -->|"1 Tx: COPY + UPSERT + NOTIFY"| RAW_EV
    SINK --> RAW_ST
    SINK --> RAW_REF

    RAW_EV -->|"Incremental (ssd + id)"| DAG
    RAW_REF --> DAG
    DAG -->|"dbt-postgres"| ANA
    DAG -.->|"DROP expired partitions<br/>(Optional Parquet Export)"| RAW_EV

    RAW_ST -.->|"NOTIFY watermark (<200B)<br/>+ SELECT WHERE updated_seq > :last"| API
    ANA -->|"SELECT only"| API
    API --> CF --> FE
```

### Hot Path (<1s Live Updates, At-Least-Once Semantics)
1. `confluent-kafka` consumes RSPS5051 XML messages from RDM's single-partition Darwin topic (`SASL_SSL`, `enable.auto.commit=False`).
2. `DarwinXmlParser` parses XML into ordered JSONB envelopes (`TS`, `schedule`, `deactivated`, `association`, `formation`); malformed frames are isolated as `DeadLetterRecord`s without stopping the stream.
3. `ScopeFilter` + bounded `RidRegistry` enrich `TS` events with `toc_code`, `origin_tiploc`, and `dest_tiploc`, filtering to `RDM_ALLOWED_TOCS` (`GW,XR` today, `*` nationwide).
4. **Two-Stage Spam-Storm Protection (`BatchCoalescer` + `ChangeDetector`):**
   - **Stage 1 — Micro-batch coalescing (250–500ms window):** Multiple `TS` messages for the same `rid` within one flush window merge in arrival order into a single updated `ServiceStateRecord` (keying stops by `(tpl, wta, wtd, wtp, pta, ptd)` so routes visiting a TIPLOC twice remain accurate).
   - **Stage 2 — Per-`rid` significance hash:** Always retains `schedule`, `deactivated`, `association`, `formation`, and any `TS` containing a new actual time (`arr.at`, `dep.at`, `pass.at`), platform/confirmation/suppression change, cancellation/late reason change, or **≥1-minute forecast shift**. Drops repeated identical/no-op CIS platform-flip spam and increments `rail_ts_noop_dropped_total`.
5. Each flush executes as **one atomic PostgreSQL transaction**:
   - `COPY raw.darwin_events (...) FROM STDIN` (coalesced, change-filtered history events).
   - Batch `UPSERT` into `raw.service_state_current`, advancing `updated_seq = nextval('raw.service_state_seq')` when `EXCLUDED.last_event_ts_utc >= raw.service_state_current.last_event_ts_utc`.
   - `SELECT pg_notify('darwin_updates', '{"max_seq": <N>, "tocs": ["GW","XR"], "count": <K>}');` — always **<200 bytes** regardless of burst size (safe under Postgres `NOTIFY`'s 8 KB limit).
   - `COMMIT` Postgres **then** invoke `consumer.commit()` on RDM Kafka. Rare crash-replays are deduplicated downstream in dbt via `(kafka_partition, kafka_offset)`.
6. FastAPI holds a single `LISTEN darwin_updates` connection, fetches changed rows (`WHERE updated_seq > :last_seq`), updates an in-memory store indexed by `toc_code` and `corridor_id` (~3,000 simultaneous UK trains fit in <15 MB RAM), and fans out **scoped** SSE deltas.

### Warm Analytical Path (5–15 min Schedule)
1. **Dagster** (`dagster-dbt`) orchestrates **`dbt-postgres`** models every 5–15 minutes with asset lineage, retries, and freshness checks.
2. dbt incrementally transforms `raw.darwin_events` (joined with `raw.ref_darwin_*` and `seeds/ref_corridors.csv`) through `bronze`, `silver`, and `gold` schemas using **`(ssd, id)`** watermarks.
3. Scheduled Dagster maintenance ops run `raw.ensure_daily_partitions(7)`, prune expired `raw.service_state_current` rows (`ssd < CURRENT_DATE - INTERVAL '2 days'`), drop expired `raw.darwin_events_*` partitions in O(1) (with an optional cold-archive Parquet export hook before `DROP TABLE`), and trigger Hourly Snapshot resync checks when sequence gaps are detected.

### Home Network Protection Strategy
Because the serving stack will run on a Raspberry Pi on home broadband, egress is strictly capped across three layers:
1. **Static Frontend Offloaded:** HTML/JS/CSS/assets live on **Cloudflare Pages** or **Vercel** (zero static bytes leave home).
2. **Cloudflare Edge Caching & Free WAF:**
   - Scoped Gold analytics endpoints return `Cache-Control: public, s-maxage=60` (or `s-maxage=300` for daily/weekly views), collapsing spikes to ~1 origin request/minute per scope.
   - Cloudflare Free WAF rate limiting (e.g., max 30 requests / 10 seconds per IP) blocks scrapers before hitting the tunnel.
   - Use a **Cloudflare Named Tunnel** on a custom domain (never temporary `trycloudflare.com` quick tunnels in production).
3. **Scoped FastAPI SSE Cap + Graceful Snapshot Fallback:**
   - All live endpoints are **scoped from Day 1** (`?corridor=reading-farringdon`, `?toc=GW,XR`, or `?tiploc=...`) — never an unfiltered national firehose.
   - FastAPI enforces **`MAX_SSE_CLIENTS = 25`** and emits an SSE heartbeat (`: ping\n\n`) every **20 seconds** (`Cache-Control: no-cache`) to prevent Cloudflare's ~100s idle `524` timeout.
   - When SSE slots are full, viewers fall back to polling `GET /v1/live/snapshot?corridor=...` every 5 seconds, edge-cached (`Cache-Control: public, s-maxage=5`).
   - Frontend uses `visibilitychange` to pause SSE streams on hidden tabs.
4. **Optional OS/Router Safety Ceiling:** Router QoS rule or Linux `tc` egress cap (1–2 Mbps max upload) protects home internet usage.

*Result:* Even under heavy portfolio spikes, worst-case home upload remains **< 100 KB/s** (~0.8 Mbps).

### Hardware & Scaling Ladder (No Re-Architecture Required)
| Phase | Scope | Est. Peak / Daily Raw (Coalesced) | Hardware | What Changes |
| :--- | :--- | :--- | :--- | :--- |
| **Phase 1 (Now)** | `GW` + `XR` | ~10–35 msg/s · ~200k–600k rows/day | Local PC → Raspberry Pi (4–8 GB, SSD recommended) | Baseline 7-sprint stack |
| **Phase 2 (Regional)** | 5–8 TOCs | ~50–120 msg/s · ~1M–2.5M rows/day | Pi 5 (8 GB + NVMe) or Mini-PC | Config: expand `RDM_ALLOWED_TOCS` + add `ref_corridors.csv` rows |
| **Phase 3 (Whole UK)** | `*` (All ~30 TOCs) | ~150–400 msg/s · ~4M–10M rows/day | Mini-PC (16–32 GB + NVMe) or VPS | Config: `RDM_ALLOWED_TOCS=*`, shorten PG `raw` retention (3–7d) + enable Parquet archive export; optionally swap in Redis pub/sub via `EventSink` for multi-replica FastAPI |

---

## 3. PostgreSQL Database Architecture & Data Contract

### Roles & Least-Privilege Grants

| Role | `raw.darwin_events` & `raw.dead_letter_events` | `raw.service_state_current` & `raw.pipeline_watermarks` | `raw.ref_darwin_*` | `bronze` / `silver` / `gold` |
| :--- | :--- | :--- | :--- | :--- |
| `ingest_writer` | `INSERT` | `SELECT, INSERT, UPDATE` (+ sequence `USAGE`) | `SELECT` | None |
| `dbt_runner` | `SELECT` (+ partition `CREATE/DROP` via Dagster maintenance role or owner) | `SELECT, DELETE` (expired `ssd` cleanup) | `SELECT, INSERT, UPDATE, TRUNCATE` | Full owner (`CREATE, SELECT, INSERT, UPDATE, DELETE`) |
| `api_reader` | None | `SELECT` | `SELECT` | `SELECT` on `gold` only |

### Alembic Migration 001 — `raw` Schema DDL Contract

```sql
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- =============================================================================
-- 1. Partitioned append-only historical event log (daily range partitions)
--    NOTE: PostgreSQL requires the partition key (ingested_at_utc) in the PK.
-- =============================================================================
CREATE TABLE raw.darwin_events (
    id                BIGINT       GENERATED ALWAYS AS IDENTITY,
    ingested_at_utc   TIMESTAMPTZ  NOT NULL,
    event_ts_utc      TIMESTAMPTZ,              -- Pport/@ts from Darwin XML
    seq_num           BIGINT,                   -- PushPortSequence (gap auditing)
    kafka_partition   SMALLINT,                 -- For exact idempotent dedup in dbt
    kafka_offset      BIGINT,                   -- Nullable for snapshot/replay loads
    event_source      TEXT         NOT NULL,    -- 'kafka' | 'snapshot' | 'replay'
    event_type        TEXT         NOT NULL,    -- 'TS' | 'schedule' | 'deactivated' | 'association' | 'formation'
    toc_code          TEXT,                     -- ATOC 2-char ('GW', 'XR', etc.; enriched from RidRegistry)
    rid               TEXT,                     -- Darwin unique service instance ID
    uid               TEXT,                     -- Timetable UID
    ssd               DATE,                     -- Scheduled start date (dbt incremental key)
    origin_tiploc     TEXT,                     -- Enriched from schedule/registry
    dest_tiploc       TEXT,                     -- Enriched from schedule/registry
    has_actual_time   BOOLEAN      NOT NULL DEFAULT FALSE,  -- Fast filter for actual arrivals/departures
    payload           JSONB        NOT NULL,    -- Normalized ordered JSONB (from XML topic)
    PRIMARY KEY (ingested_at_utc, id)
) PARTITION BY RANGE (ingested_at_utc);

-- Minimal partition-local indexes (NO GIN index on payload JSONB for write speed)
CREATE INDEX idx_raw_darwin_events_rid_id      ON raw.darwin_events (rid, id);
CREATE INDEX idx_raw_darwin_events_ssd_toc     ON raw.darwin_events (ssd, toc_code, event_type);
CREATE INDEX idx_raw_darwin_events_kafka_pos   ON raw.darwin_events (kafka_partition, kafka_offset)
    WHERE kafka_offset IS NOT NULL;

-- Safety net partition (alert in Dagster/Prometheus if row count > 0)
CREATE TABLE raw.darwin_events_default PARTITION OF raw.darwin_events DEFAULT;

-- Helper called on ingestor startup & daily Dagster job to pre-create 7 days ahead
CREATE OR REPLACE FUNCTION raw.ensure_daily_partitions(days_ahead INT DEFAULT 7)
RETURNS VOID LANGUAGE plpgsql AS $$
DECLARE
    d DATE;
    p_name TEXT;
    p_start TIMESTAMPTZ;
    p_end   TIMESTAMPTZ;
BEGIN
    FOR d IN SELECT generate_series(CURRENT_DATE - 1, CURRENT_DATE + days_ahead, INTERVAL '1 day')::DATE LOOP
        p_name  := format('darwin_events_%s', to_char(d, 'YYYY_MM_DD'));
        p_start := (d::TIMESTAMP AT TIME ZONE 'UTC');
        p_end   := ((d + 1)::TIMESTAMP AT TIME ZONE 'UTC');
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS raw.%I PARTITION OF raw.darwin_events FOR VALUES FROM (%L) TO (%L)',
            p_name, p_start, p_end
        );
    END LOOP;
END;
$$;

-- =============================================================================
-- 2. Live state table: 1 row per active RID (~30k-60k rows/day even nationwide)
--    Dedicated sequence advances on BOTH INSERT and UPDATE so FastAPI can tail
--    WHERE updated_seq > :last_seq cleanly.
-- =============================================================================
CREATE SEQUENCE raw.service_state_seq;

CREATE TABLE raw.service_state_current (
    rid                 TEXT         PRIMARY KEY,
    updated_seq         BIGINT       NOT NULL DEFAULT nextval('raw.service_state_seq'),
    uid                 TEXT,
    headcode            TEXT,                    -- Darwin trainId (e.g. '1A23', '9U45')
    ssd                 DATE         NOT NULL,
    toc_code            TEXT         NOT NULL,   -- 'GW', 'XR', etc.
    is_passenger        BOOLEAN      NOT NULL DEFAULT TRUE,
    is_cancelled        BOOLEAN      NOT NULL DEFAULT FALSE,
    is_deactivated      BOOLEAN      NOT NULL DEFAULT FALSE,
    origin_tiploc       TEXT,
    dest_tiploc         TEXT,
    last_reported_tpl   TEXT,
    delay_minutes       SMALLINT,                -- Latest observed/forecast delay at current point
    late_reason_code    SMALLINT,
    canc_reason_code    SMALLINT,
    last_event_ts_utc   TIMESTAMPTZ  NOT NULL,
    updated_at_utc      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    state_hash          TEXT         NOT NULL,   -- Hash used by ChangeDetector across restarts
    calling_points      JSONB        NOT NULL    -- Ordered array of stop states (schedule + merged TS)
);

CREATE INDEX idx_service_state_updated_seq ON raw.service_state_current (updated_seq);
CREATE INDEX idx_service_state_toc_ssd     ON raw.service_state_current (toc_code, ssd)
    WHERE NOT is_deactivated;

-- =============================================================================
-- 3. Dead-letter queue (isolates malformed XML/validation failures)
-- =============================================================================
CREATE TABLE raw.dead_letter_events (
    id                BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ingested_at_utc   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    kafka_topic       TEXT,
    kafka_partition   SMALLINT,
    kafka_offset      BIGINT,
    error_reason      TEXT         NOT NULL,
    raw_payload       TEXT         NOT NULL
);

-- =============================================================================
-- 4. Reference data (loaded from Darwin _v99 reference file; TIPLOC-native)
-- =============================================================================
CREATE TABLE raw.ref_darwin_locations (
    tiploc         TEXT PRIMARY KEY,
    crs            TEXT,
    toc_code       TEXT,
    location_name  TEXT NOT NULL,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE raw.ref_darwin_tocs (
    toc_code       TEXT PRIMARY KEY,
    toc_name       TEXT NOT NULL,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE raw.ref_darwin_reasons (
    reason_type    TEXT     NOT NULL,  -- 'late' | 'cancelled'
    reason_code    SMALLINT NOT NULL,
    reason_text    TEXT     NOT NULL,
    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (reason_type, reason_code)
);

-- =============================================================================
-- 5. Pipeline watermarks (tracks sequence continuity & snapshot resyncs)
-- =============================================================================
CREATE TABLE raw.pipeline_watermarks (
    pipeline_name      TEXT        PRIMARY KEY,
    last_seq_num       BIGINT,
    last_event_ts_utc  TIMESTAMPTZ,
    last_snapshot_utc  TIMESTAMPTZ,
    updated_at_utc     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### Retention, Cold-Archive Seam & Reference Data
- **O(1) Partition Retention:** Drop expired `raw.darwin_events_YYYY_MM_DD` partitions older than **14–30 days** (or **3–7 days** when running whole-UK on a Pi/Mini-PC) via `DROP TABLE` in Dagster — zero `DELETE`/`VACUUM` bloat on SD/SSD storage.
- **Cold-Archive Seam (Optional Future):** Before dropping a partition, a future Dagster asset can export that day's rows to **compressed Parquet** (local NVMe, NAS, S3, or Cloudflare R2) for multi-year raw history outside Postgres.
- **Active-State Pruning:** Delete finished rows from `raw.service_state_current` where `ssd < CURRENT_DATE - INTERVAL '2 days'`, keeping active-state scans instant (~30k–60k rows/day even nationwide).
- **Nationwide dbt Incremental Grain (User-Owned `dbt/`):** Incremental models watermark on **`(ssd, id)`** (processing only the rolling 2-day `ssd` window + new `id`s) and deduplicate crash-replays using `(kafka_partition, kafka_offset)`. Pre-aggregate Gold marts by `(time_bucket, toc_code, tiploc, corridor_id)` so query latency stays independent of history depth.
- **Reference Data & Coordinates:** Darwin's `_v99` reference file populates `raw.ref_darwin_*` (`TIPLOC ↔ CRS ↔ station name`, TOC names, late/cancellation reason texts). Because `_v99` **does not include latitude/longitude coordinates**, add `dbt/seeds/ref_station_coords.csv` (from NaPTAN/OSM) later if plotting geographic maps.

---

## 4. Full Technology Stack & Rationale

| Tool | Layer | Rationale |
| :--- | :--- | :--- |
| **Python `3.12` (pinned via `uv`)** | Runtime & Packaging | System Python is `3.14.3`, which risks wheel/compatibility lag with `dbt-core` and `dagster`. Pinning `3.12` via `.python-version` and `uv` ensures deterministic builds and fast lockfile installs (`uv.lock`). |
| **`confluent-kafka`** | Ingestion | Official C-backed (`librdkafka`) Kafka client for RDM Confluent Cloud (`SASL_SSL`, manual offset commits, `list_topics()` ACL checks). Publishes prebuilt Python `3.12` wheels for both Windows (`win_amd64`) and Raspberry Pi (`manylinux_2_28_aarch64`). |
| **`certifi`** | TLS Trust Store | Reliable cross-platform CA bundle (`ssl.ca.location`) for Confluent Cloud TLS on Windows, slim Docker containers, and Raspberry Pi OS (paired with `ca-certificates` in images). |
| **`lxml` (+ `lxml-stubs`)** | XML Parsing | Fast C-backed XML parser for RDM's RSPS5051 Darwin Push Port XML topic (preserves calling-point order cleanly while avoiding RDM JSON/Avro bugs). |
| **`httpx` *(Sprint 2)*** | Snapshot Hydration | Async/sync HTTP client for RDM's HTTPS Hourly Snapshots API and `_v99` reference refresh (zero S3/Azure bucket needed on a Pi). |
| **`pydantic` v2 + `pydantic-settings`** | Contracts & Config | Validates normalized Darwin envelopes and `EventSource`/`EventSink` payloads, routes bad frames to dead letters, and enforces fail-fast typed `.env` config. |
| **`structlog`** | Observability | Emits machine-parseable JSON logs with bound context (`rid`, `toc_code`, `ssd`, `batch_size`, `latency_ms`). |
| **`tenacity`** | Resilience | Declarative exponential backoff + jitter for Kafka, Snapshot HTTP, and Postgres reconnects. |
| **`prometheus-client`** | Metrics | Exposes `/metrics` with counters/gauges/histograms (`rail_events_received_total`, `rail_events_emitted_total`, `rail_filtered_out_total`, `rail_ts_noop_dropped_total`, `rail_unmatched_rid_events_total`, `rail_dead_letter_events_total`, `rail_sequence_gaps_total`, `rail_kafka_connected`, `rail_batch_flush_duration_seconds`). |
| **`psycopg[binary,pool]` (v3)** | Postgres Driver | Modern successor to `psycopg2`; supports pooling, async `LISTEN/NOTIFY` for FastAPI, and fast binary `COPY`. |
| **`alembic`** | Migrations | Versioned migrations for schemas, least-privilege roles, daily partitions, sequences, and indexes. |
| **`ruff` + `mypy` + `pytest` + `pre-commit`** | Quality & Testing | Fast linting/formatting, static typing, fixture-driven unit tests, and automated git hooks. |
| **`dbt-core` + `dbt-postgres` + `sqlfluff`** | Modeling *(User-Owned)* | Full analytical SQL (`PERCENTILE_CONT`, `DATE_TRUNC`, `JSONB`, window functions) with dbt-aware SQL linting. |
| **`dagster` + `dagster-dbt`** | Orchestration | Lightweight asset-based orchestrator for dbt runs, lineage UI, partition rotation, active-state pruning, and snapshot syncs. |
| **`fastapi` + `uvicorn`** | Serving API | Async-first framework ideal for scoped SSE fan-out, OpenAPI docs, and low memory overhead. |
| **Docker Compose + GHCR + Buildx** | Packaging & CI/CD | Local-to-Pi parity (`docker-compose.yml` + `docker-compose.prod.yml`) with off-Pi `linux/arm64` image builds. |
| **Cloudflare Named Tunnel** | Ingress & Edge | Zero open router ports, per-scope edge caching, free WAF rate limiting, TLS termination. |

### Intentionally Skipped Tools & Optional Future RDM Add-Ons
- **Skipped (Local Kafka / Redpanda, Spark, Airflow):** RDM's Confluent Cloud **is already the durable upstream Kafka broker** — running another broker on a Raspberry Pi adds unnecessary RAM/CPU/ops overhead. Our `EventSink` Protocol leaves a clean seam to plug in Redis Streams or NATS later only if multi-replica fan-out at whole-UK scale requires it.
- **Optional Future RDM Enrichments (all free):**
  - `NWR Passenger Train Allocation and Consist` (PTAC / WebGEMINI, Kafka) — planned rolling stock classes/unit numbers (e.g., GWR IET Class 800/802, Elizabeth line Class 345).
  - `NWR Train Performance Insights Sample Data` (File, Dec 2026 release covering Dec 2025–Sep 2026) — optional instant multi-month historical backfill for Gold analytics.
  - `NWR CORPUS` v2.0 (File, monthly) — only needed if later cross-referencing STANOX-based Network Rail datasets.

### Data Licensing & Attribution
- Portfolio UI and public API responses must display required **National Rail / Darwin attribution** (and OGL v3.0 attribution if any Network Rail datasets are added later).
- Public endpoints serve derived telemetry, corridor views, and historical aggregates — never redistribute raw unmodified Darwin feeds as-is.

---

## 5. Target Repository Structure

```text
rail-telemetry-tracker/
├── .github/
│   └── workflows/               # CI (ruff, mypy, pytest, sqlfluff, dbt parse) & CD (GHCR + Pi deploy)
├── docs/
│   ├── IMPLEMENTATION_PLAN.md   # This master plan
│   └── SPRINT_1_PLAN.md         # Detailed Sprint 1 execution plan
├── ingestion/                   # Pluggable RDM Kafka consumer, XML parser, state engine & replay CLI
│   ├── src/rail_ingest/
│   │   ├── __init__.py
│   │   ├── config.py            # pydantic-settings (fail-fast env validation)
│   │   ├── logging.py           # structlog JSON logging
│   │   ├── metrics.py           # prometheus-client counters/gauges/histograms
│   │   ├── contracts.py         # Pydantic v2 models + EventSource/EventSink Protocols
│   │   ├── darwin_parser.py     # lxml XML → ordered DarwinEventEnvelope / DeadLetterRecord
│   │   ├── state_engine.py      # Bounded RidRegistry + BatchCoalescer + ChangeDetector
│   │   ├── kafka_source.py      # confluent-kafka consumer, ACL check, seq-gap & silence watchdog
│   │   ├── snapshot_client.py   # (Sprint 2) httpx RDM Hourly Snapshot API & _v99 ref loader
│   │   ├── sinks/
│   │   │   ├── __init__.py
│   │   │   ├── jsonl_sink.py    # (Sprint 1) Thread-safe append-only JSONL fixture writer
│   │   │   └── postgres_sink.py # (Sprint 2) psycopg v3 COPY + UPSERT + NOTIFY atomic sink
│   │   ├── replay_cli.py        # (Sprint 2) Offline JSONL → Postgres replay CLI
│   │   └── main.py              # Orchestrates Source → Parser → StateEngine → Sink + /metrics
│   ├── tests/
│   │   └── fixtures/            # Small scrubbed Darwin XML & JSONL test fixtures
│   ├── pyproject.toml           # uv project, dependencies, ruff/mypy/pytest config
│   └── Dockerfile
├── migrations/                  # Alembic migrations (daily-partitioned raw schema, roles, sequences)
├── dbt/                         # USER-OWNED: dbt_project.yml, profiles.yml, seeds/ref_corridors.csv, models/{bronze,silver,gold}
├── orchestration/               # Dagster project (dagster-dbt, partition mgmt, snapshot sync, Parquet seam)
├── api/                         # FastAPI scoped Gold REST API + SSE live stream (LISTEN darwin_updates)
├── docker-compose.yml           # Local PC stack (Postgres, ingestor, Dagster, API)
├── docker-compose.prod.yml      # Raspberry Pi overrides (cloudflared, log rotation, mem limits)
├── .pre-commit-config.yaml
├── .python-version              # Pinned to 3.12
├── .env.example                 # Template only — never commit real .env credentials
├── .gitignore
├── requirements.txt             # Sprint 1 dependency summary (paired with uv.lock in Sprint 1)
└── README.md
```

---

## 6. Seven-Sprint Roadmap (PC-First, Raspberry Pi Last, Whole-UK Ready)

Each sprint is scoped to ~2–2.5 hours with an explicit **review gate** before proceeding to the next.

| Sprint | Focus | Key Deliverables | Review Gate |
| :--- | :--- | :--- | :--- |
| **Sprint 1** | RDM Kafka Ingestion Worker (Local PC) | `uv` project (Python `3.12`), `confluent-kafka` consumer (`SASL_SSL`), startup `list_topics()` ACL check, `lxml` XML→ordered JSONB + Pydantic v2 contracts, bounded `RidRegistry` (`RDM_ALLOWED_TOCS=GW,XR` or `*`), 500ms `BatchCoalescer` + `ChangeDetector`, Prometheus metrics (`rail_sequence_gaps_total`, `rail_ts_noop_dropped_total`, `rail_filtered_out_total`), `JsonlFileSink`, live `FRNDXR` (Farringdon) verification | Review code, lint/type/unit tests, live smoke test & captured `.jsonl` fixture |
| **Sprint 2** | Partitioned Postgres, Alembic, Snapshot Hydrator & Replay CLI | Local Postgres (Docker), Alembic Migration 001 (daily-partitioned `raw.darwin_events`, `raw.service_state_current`, `raw.dead_letter_events`, `raw.ref_darwin_*`, least-privilege roles), atomic `PostgresCopySink` (`COPY` + `UPSERT` + <200B `NOTIFY` + post-commit Kafka offset commit), RDM Hourly Snapshot HTTPS hydrator + `_v99` reference loader, offline `replay_cli` | Review DDL, partition creation, restart recovery, batch latency, `NOTIFY` payload & replay test |
| **Sprint 3** | Local Docker Compose & CI Foundation | Multi-stage Dockerfiles (`python:3.12-slim` + `ca-certificates`), `docker-compose.yml` with healthchecks, `pre-commit`, GitHub Actions CI (`ruff`, `mypy`, `pytest`) | Verify full local stack via `docker compose up` & green CI |
| **Sprints 4–5** | Data Modeling & Orchestration *(User-Owned dbt)* | Wire `dbt-postgres`, `SQLFluff`, and `seeds/ref_corridors.csv` (data-driven corridors so new UK lines = seed rows, not code); **you build all Bronze/Silver/Gold SQL models** using `(ssd, id)` incremental grain & `(kafka_partition, kafka_offset)` dedup; Dagster schedules dbt (5–15 min), daily partition maintenance (`ensure_daily_partitions` + O(1) `DROP TABLE` with optional Parquet cold-archive hook), active-state pruning (`ssd < today - 2d`), and hourly snapshot resync check | Optional SQL/dbt review; verify Dagster lineage, incremental speed & partition rotation |
| **Sprint 6** | Scoped FastAPI Serving & Portfolio Integration | Async FastAPI (`api_reader`) with in-memory `toc`/`corridor`-indexed state store, `LISTEN darwin_updates` tailing `updated_seq`, **scoped SSE** (`GET /v1/stream?corridor=...` or `?toc=...`, `MAX_SSE_CLIENTS=25`, 20s heartbeat), edge-cached scoped `/v1/live/snapshot` & Gold analytics endpoints, `/v1/status` freshness & sequence-gap health, National Rail attribution metadata | Review API contracts, scoped SSE fan-out, fallback caching & local portfolio client |
| **Sprint 7** | CI/CD, Raspberry Pi & Cloudflare *(Final)* | Multi-arch `linux/arm64` Docker Buildx → GHCR (verifying `confluent-kafka` ARM64 wheel + `ca-certificates` + NTP clock sync), GitHub Actions deploy, `docker-compose.prod.yml` (memory limits, log rotation, SSD volume guidance), Cloudflare Named Tunnel, per-scope edge caching & WAF rate limit | End-to-end 24/7 Pi verification, reconnect/gap-recovery test & public endpoint check |

---

## 7. Prerequisites & Local Environment Notes

Checked on the current Windows workspace:
- **Ready:** `git 2.52.0` (global `user.name` and `user.email` configured) and `uv 0.11.16`.
- **Python Version Note:** System Python is `3.14.3`. Because `dbt-core` and `dagster` lag behind brand-new Python releases, we pin **`3.12`** via `.python-version` so `uv` manages the compatible interpreter cleanly.
- **Needed for Sprint 1 Checkpoint 4 (Live Smoke Test):** Free **Rail Data Marketplace (`raildata.org.uk`)** account subscribed to:
  - **`Darwin Real Time Train Information`** (Pub/Sub Kafka — copy exact `bootstrap server`, `SASL mechanism`, `security protocol`, `Consumer key`, `Consumer secret`, assigned `group.id`, and **XML topic** name from the product tab).
  - **`Darwin Real Time Train Information snapshots`** (HTTPS API — used starting Sprint 2 for cold-start/gap resync).
  - **`Darwin Timetable Files`** (includes the `_v99` reference file — used starting Sprint 2 for `TIPLOC ↔ CRS ↔ station name`, TOCs, and reason codes).
  - *Tip:* Verify Kafka ACLs immediately on first login via `list_topics()` (some newly provisioned RDM subscriptions experience transient `TOPIC_AUTHORIZATION_FAILED`).
- **Needed before Sprint 2 / Sprint 3:** **Docker Desktop for Windows** (currently not installed / not on `PATH`), used for local PostgreSQL and Docker Compose parity before deploying to the Raspberry Pi.
- **Needed before Sprint 7 (Final):** Raspberry Pi running 64-bit OS (`arm64`, recommended ≥4 GB RAM, **USB SSD strongly recommended** over SD card for continuous PostgreSQL writes), accurate **NTP clock sync** (Darwin Push Port discards messages appearing >10 min stale), and a custom domain on Cloudflare (Free plan) for the Named Tunnel.
