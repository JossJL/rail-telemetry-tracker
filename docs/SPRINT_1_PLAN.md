# Sprint 1 Plan — Local Python RDM Darwin Kafka Ingestion Worker

> **Duration Target:** ~2–2.5 hours (4 review checkpoints)
> **Status:** Planned — awaiting review before writing any Python code.

---

## 1. Objective & Scope

### Objective
Build and verify a production-quality, pluggable Python ingestion worker for the **Rail Data Marketplace (RDM)** **`Darwin Real Time Train Information`** Push Port v18 **XML** Kafka stream (Confluent Cloud). The worker must:
- Consume RSPS5051 XML messages cleanly using `confluent-kafka` (`SASL_SSL`, manual offset commits, startup `list_topics()` ACL verification).
- Parse XML into ordered JSONB `DarwinEventEnvelope` records via `lxml` + Pydantic v2, isolating malformed frames as `DeadLetterRecord`s.
- Maintain a bounded, TTL-evicted **`RidRegistry`** so `TS` updates (which omit `toc`) are filtered dynamically by **`RDM_ALLOWED_TOCS=GW,XR`** today — and **`*` (whole UK)** tomorrow with zero code changes.
- Protect downstream storage from CIS platform-flip spam storms via **two-stage coalescing & significance-hash deduplication** (preserving all actuals, schedules, cancellations, platform changes, and ≥1-minute forecast shifts).
- Expose Prometheus metrics (including `PushPortSequence` gap detection and spam-drop counters) and write live records to `.jsonl` for offline Sprint 2 Postgres replay.
- **Verify live in Checkpoint 4** that **`FRNDXR` (Farringdon)** Elizabeth line movements and forecasts arrive directly on the Darwin XML stream.

### Out of Scope for Sprint 1
- PostgreSQL persistence, daily partitioning, `psycopg` v3 `COPY`, `UPSERT`, and `LISTEN/NOTIFY` (**Sprint 2**).
- Alembic Migration 001 (**Sprint 2**).
- `httpx` RDM Hourly Snapshots API hydrator, `_v99` reference loader, and offline `replay_cli` (**Sprint 2**).
- Dockerfiles, `docker-compose.yml`, and GitHub Actions CI (**Sprint 3**).
- `dbt` project initialization and Bronze/Silver/Gold models (**Sprints 4–5**, user-owned).

---

## 2. Tooling & Dependencies (Sprint 1)

- **Python:** Pinned to **`3.12`** via root `.python-version` and managed by **`uv`** (avoids wheel/compatibility lag with system Python `3.14.3` when adding `dbt-core` / `dagster`).
- **Runtime Dependencies:**
  - `confluent-kafka>=2.6.0` — `librdkafka`-backed Kafka client (prebuilt `cp312` wheels on Windows `win_amd64` and Raspberry Pi `manylinux_2_28_aarch64`)
  - `certifi>=2024.8.0` — Cross-platform CA bundle for Confluent Cloud `SASL_SSL`
  - `lxml>=5.3.0` — Fast XML parser preserving RSPS5051 calling-point order
  - `pydantic>=2.10.0` — Strict v2 data contracts (`RawMessage`, `DarwinEventEnvelope`, `ServiceStateRecord`, `FlushBatch`, `DeadLetterRecord`)
  - `pydantic-settings>=2.7.0` — Fail-fast typed `.env` configuration loader
  - `structlog>=24.4.0` — Structured JSON logging with bound context
  - `tenacity>=9.0.0` — Exponential backoff + jitter for connection retries
  - `prometheus-client>=0.21.0` — Local HTTP `/metrics` endpoint
- **Dev Dependencies:**
  - `ruff>=0.8.0` — Linting and code formatting
  - `mypy>=1.13.0` — Static type checking
  - `lxml-stubs>=0.5.1` — Type stubs for `lxml`
  - `pytest>=8.3.0` — Unit testing against scrubbed XML/JSONL fixtures
  - `pre-commit>=4.0.0` — Automated git hooks

*(Note: `httpx`, `psycopg[binary,pool]`, and `alembic` are introduced in Sprint 2.)*

---

## 3. Planned File Layout & Module Responsibilities

```text
.python-version                         # Pins Python 3.12
.env.example                            # Documented RDM config template (no real secrets)
.pre-commit-config.yaml                 # ruff + mypy hooks
ingestion/
├── pyproject.toml                      # uv project, deps, ruff/mypy/pytest config
├── src/rail_ingest/
│   ├── __init__.py
│   ├── config.py                       # pydantic-settings Settings class
│   ├── logging.py                      # structlog JSON processor configuration
│   ├── metrics.py                      # prometheus-client counters, gauges, histograms
│   ├── contracts.py                    # Pydantic v2 models + EventSource / EventSink Protocols
│   ├── darwin_parser.py                # lxml RSPS5051 XML → ordered DarwinEventEnvelope / DeadLetterRecord
│   ├── state_engine.py                 # Bounded RidRegistry + BatchCoalescer + ChangeDetector
│   ├── kafka_source.py                 # confluent-kafka SASL_SSL consumer, ACL check, seq-gap & watchdog
│   ├── sinks/
│   │   ├── __init__.py
│   │   └── jsonl_sink.py               # Thread-safe append-only JSONL fixture writer (Sprint 1 sink)
│   └── main.py                         # Orchestrates Source → Parser → StateEngine → Sink + /metrics
└── tests/
    ├── __init__.py
    ├── fixtures/                       # Small scrubbed Darwin XML test fixtures
    ├── test_darwin_parser.py           # Schedule, TS, cancellation, duplicate TIPLOCs, malformed XML
    ├── test_state_engine.py            # TOC allowlist, '*' nationwide mode, TS spam coalescing, TTL eviction
    └── test_kafka_source.py            # ACL check, offset commit ordering, seq-gap detector, watchdog & shutdown
```

### Core Interfaces (`contracts.py`)
Pluggable `Protocol` seams keep Sprint 1 decoupled from Postgres and let future transports/sinks drop in cleanly:
- **`EventSource`:** `poll_batch(max_messages, timeout_s) -> list[RawMessage]`, `commit() -> None`, `close() -> None` (implemented by `KafkaSource` in Sprint 1; `JsonlReplaySource` & `SnapshotHydrator` in Sprint 2).
- **`EventSink`:** `write_batch(batch: FlushBatch) -> None`, `load_active_states() -> list[ServiceStateRecord]`, `close() -> None` (implemented by `JsonlFileSink` in Sprint 1; `PostgresCopySink` in Sprint 2; future `RedisStreamsSink`/`NatsSink` if needed at whole-UK scale).
- **Models:**
  - `RawMessage`: `topic`, `partition`, `offset`, `received_at_utc`, `payload_bytes`, `headers`.
  - `DarwinEventEnvelope`: `ingested_at_utc`, `event_ts_utc`, `seq_num`, `kafka_partition`, `kafka_offset`, `event_source`, `event_type` (`"TS" | "schedule" | "deactivated" | "association" | "formation"`), `toc_code`, `rid`, `uid`, `ssd`, `origin_tiploc`, `dest_tiploc`, `has_actual_time`, `payload` (ordered dict/arrays).
  - `ServiceStateRecord`: `rid`, `uid`, `headcode`, `ssd`, `toc_code`, `is_passenger`, `is_cancelled`, `is_deactivated`, `origin_tiploc`, `dest_tiploc`, `last_reported_tpl`, `delay_minutes`, `late_reason_code`, `canc_reason_code`, `last_event_ts_utc`, `state_hash`, `calling_points`.
  - `DeadLetterRecord`: `ingested_at_utc`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `error_reason`, `raw_payload`.
  - `FlushBatch`: `history_events`, `state_upserts`, `dead_letters`, `max_seq_num`.

### Configuration Keys (`config.py` / `.env.example`)
- `RDM_KAFKA_BOOTSTRAP_SERVERS` — Exact Confluent Cloud bootstrap host from RDM product tab.
- `RDM_KAFKA_SASL_MECHANISM` — Default `PLAIN` (match RDM product tab verbatim).
- `RDM_KAFKA_SECURITY_PROTOCOL` — Default `SASL_SSL` (match RDM product tab verbatim).
- `RDM_KAFKA_USERNAME` — RDM Consumer key.
- `RDM_KAFKA_PASSWORD` — RDM Consumer secret.
- `RDM_KAFKA_GROUP_ID` — RDM-assigned consumer group ID (only one consumer group allowed per subscription).
- `RDM_KAFKA_TOPIC` — Darwin **XML** topic name (never JSON/Avro).
- `RDM_SSL_CA_LOCATION` — Optional override; defaults to `certifi.where()`.
- `RDM_ALLOWED_TOCS` — Comma-separated ATOC codes (`GW,XR`) or `*` for whole-UK ingestion.
- `FLUSH_INTERVAL_MS` — Default `500` (250–500ms micro-batch window).
- `FLUSH_MAX_BATCH` — Default `500` messages per flush cycle.
- `WATCHDOG_TIMEOUT_S` — Default `60` (triggers alert/reconnect if silent).
- `METRICS_PORT` — Default `9100`.
- `RECORD_JSONL_PATH` — Optional append-only `.jsonl` output path (gitignored).
- `LOG_LEVEL` — Default `INFO`.

### Two-Stage Spam-Storm Protection (`state_engine.py`)
1. **Stage 1 — Micro-Batch Coalescing (250–500ms window):** Merges multiple `TS` updates for the same `rid` within a flush cycle in arrival order. Stop updates are keyed by the **composite key `(tpl, wta, wtd, wtp, pta, ptd)`** so services calling at the same TIPLOC twice are never conflated.
2. **Stage 2 — Per-`rid` Significance Hash (`ChangeDetector`):**
   - Hash covers: all actual timestamps (`arr.at`, `dep.at`, `pass.at`), platform (`plat`, `plat_confirmed`, `plat_suppressed`), cancellation/suppression flags, late/cancellation reason codes, and **minute-bucketed forecast times (`et`)**.
   - **Always emitted:** `schedule`, `deactivated`, `association`, `formation`, and any `TS` with a new actual time or changed significance hash.
   - **Dropped & counted:** Identical/no-op CIS platform-flip spam (`rail_ts_noop_dropped_total`).
   - **Bounded memory:** Hourly eviction drops records with `ssd < today - 2 days`, keeping RAM under ~25 MB even when `RDM_ALLOWED_TOCS=*`.

### Prometheus Metrics (`metrics.py`)
- `rail_events_received_total{event_type}` (Counter)
- `rail_events_emitted_total{toc_code, event_type}` (Counter)
- `rail_filtered_out_total{reason}` (Counter — e.g., excluded TOC)
- `rail_ts_noop_dropped_total{toc_code}` (Counter — spam-storm suppression)
- `rail_unmatched_rid_events_total{event_type}` (Counter — `TS` arriving before `schedule` on cold start)
- `rail_dead_letter_events_total{reason}` (Counter)
- `rail_sequence_gaps_total` (Counter — total skipped `PushPortSequence` numbers)
- `rail_kafka_connected` (Gauge: `1` / `0`)
- `rail_last_message_timestamp_seconds` (Gauge)
- `rail_batch_flush_duration_seconds` (Histogram)

---

## 4. Breakdown & Review Checkpoints (~2–2.5 Hours)

| Checkpoint | Est. Time | Work Completed | Review Gate |
| :--- | :--- | :--- | :--- |
| **Checkpoint 1** | ~20 min | Create `.python-version` (`3.12`), `.env.example` (RDM Kafka vars + `RDM_ALLOWED_TOCS=GW,XR`), `.pre-commit-config.yaml`, `ingestion/pyproject.toml`, run `uv sync` | Review dependency pins (`confluent-kafka`, `certifi`, `lxml`) and tool configs (`ruff`, `mypy`, `pytest`) |
| **Checkpoint 2** | ~35 min | Implement `config.py`, `logging.py`, `contracts.py`, `darwin_parser.py` (XML parser for `schedule`, `TS`, `deactivated`, `association`, `formation`, duplicate TIPLOC stops, dead-lettering) + `tests/test_darwin_parser.py` | Review Pydantic v2 contracts, Protocols, XML ordering accuracy & dead-letter tests |
| **Checkpoint 3** | ~45 min | Implement `metrics.py`, `state_engine.py` (`RidRegistry`, `BatchCoalescer`, `ChangeDetector`), `sinks/jsonl_sink.py`, `kafka_source.py` (Confluent Cloud `SASL_SSL`, startup `list_topics()` ACL check, manual offset commits, sequence-gap detector, silence watchdog), `main.py` + `tests/test_state_engine.py` & `tests/test_kafka_source.py` | Review spam suppression, TTL eviction, ACL failure handling, commit ordering & clean shutdown |
| **Checkpoint 4** | ~30 min | Live smoke test with real RDM Darwin credentials: verify `list_topics()` ACL visibility, confirm live `GW` & `XR` events including **`FRNDXR` (Farringdon)**, verify `rail_ts_noop_dropped_total` & `rail_sequence_gaps_total`, record 5–15 min `.jsonl` fixture, inspect `http://localhost:9100/metrics`, verify clean `Ctrl+C` shutdown | Confirm live telemetry quality, Farringdon visibility, and captured replay fixture for Sprint 2 |

---

## 5. Verification Commands & Definition of Done

Run from `ingestion/`:
```powershell
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv run pytest -v
```

Live smoke test (requires local `.env` populated from `.env.example`):
```powershell
uv run python -m rail_ingest.main
```

**Definition of Done:**
- All lint, format, type-check, and unit test commands exit `0`.
- Startup `list_topics()` ACL check succeeds and live consumer connects cleanly via `SASL_SSL` (`certifi` CA bundle).
- Structured JSON logs emit parsed `GW` and `XR` events (and cleanly log any dead letters or unmatched cold-start `TS` events without crashing).
- `http://localhost:9100/metrics` serves populated counters, gauges, and histograms (including `rail_ts_noop_dropped_total`, `rail_filtered_out_total`, and `rail_sequence_gaps_total`).
- **`FRNDXR` (Farringdon)** Elizabeth line events are verified live on the Darwin XML stream and documented.
- A 5–15 minute `.jsonl` sample recording is captured locally (gitignored) ready for Sprint 2 Postgres replay testing (plus tiny scrubbed XML/JSONL fixtures committed under `ingestion/tests/fixtures/`).
- Pressing `Ctrl+C` shuts down cleanly via `consumer.close()` with zero hung threads.

---

## 6. Sprint 1 Pitfalls & Operational Guardrails

1. **Single Consumer Group Limit:** RDM only provisions **1 consumer group per subscription**. Never run two live worker instances against the same credentials concurrently — use recorded `.jsonl` fixtures for offline dev/testing.
2. **Startup ACL Verification (`list_topics()`):** Newly activated RDM Kafka subscriptions occasionally authenticate via SASL but expose zero topics (`TOPIC_AUTHORIZATION_FAILED`). Run a fail-fast `list_topics(timeout=10)` check on startup with a clear actionable error message.
3. **Consume XML, Not JSON or Avro:** RDM's Darwin JSON topic has a documented bug that loses calling-point ordering (with incomplete inner-layer schemas), and Avro wraps raw JSON in JMS. Always consume the **XML topic** (RSPS5051 XSD).
4. **Duplicate TIPLOC Composite Keys:** Services can visit the same TIPLOC twice (e.g., loops/reversals). Always key calling points by **`(tpl, wta, wtd, wtp, pta, ptd)`** when merging `TS` updates, never by `tpl` alone.
5. **CIS Platform-Flip Spam Storms:** Operators (including `XR` and Greater Anglia) periodically emit >1/sec redundant platform confirmations per train. Ensure `BatchCoalescer` + `ChangeDetector` tests cover sustained duplicate-update bursts so `rail_ts_noop_dropped_total` increments while real changes still pass through.
6. **Nightly Sequence Gaps & Clock Sync (NTP):** Late-2026 RDM community reports documented intermittent ~02:40 UTC `PushPortSequence` gaps. Track `seq_num` continuity with `rail_sequence_gaps_total` (never crash on gaps), and keep host system clocks NTP-synced (Darwin discards messages appearing >10 min old).
7. **Cold-Start Unmatched `TS` Updates:** Before Sprint 2 adds the Hourly Snapshots API hydrator, a cold start will briefly receive `TS` messages for already-running trains whose `schedule` arrived earlier. Increment `rail_unmatched_rid_events_total` and drop safely until the service's next `schedule` message arrives.
8. **Windows `Ctrl+C` (`SIGINT`) & Manual Commit Safety:** Drive the poll loop with a `threading.Event` stop flag; flush the final batch to `EventSink` **before** committing Kafka offsets, then call `consumer.close()` inside a `finally` block with `tenacity` backoff (`min=15s`, `max=300s` + jitter on repeated broker errors).
9. **Secrets Hygiene:** Real RDM credentials (`RDM_KAFKA_USERNAME`, `RDM_KAFKA_PASSWORD`, `RDM_KAFKA_GROUP_ID`) live only in `.env` (gitignored). Never paste credentials or real unredacted tokens into code, tests, fixtures, or git commits.
