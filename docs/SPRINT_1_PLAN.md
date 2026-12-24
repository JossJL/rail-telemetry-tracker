# Sprint 1 Plan — Local Python STOMP Ingestion Worker

> **Duration Target:** ~2 hours (4 review checkpoints)
> **Status:** Planned — awaiting review before writing any Python code.

---

## 1. Objective & Scope

### Objective
Build and verify a production-quality, local Python STOMP ingestion worker for Network Rail's TRUST train movements feed (`EF` GWR and `XR` Elizabeth line) that validates incoming events with Pydantic v2, isolates malformed payloads via dead-letter handling, survives disconnects safely, exposes Prometheus metrics, and records live frames to `.jsonl` for offline development and testing.

Additionally, **verify live whether Elizabeth line Central Operating Section (Farringdon) movements appear directly in Network Rail's TRUST feed.**

### Out of Scope for Sprint 1
- PostgreSQL persistence, connection pooling, and `LISTEN/NOTIFY` (**Sprint 2**).
- Alembic schema migrations (**Sprint 2**).
- Dockerfiles and Docker Compose (**Sprint 3**).
- `dbt` project initialization and models (**Sprints 4–5**, user-owned).

---

## 2. Tooling & Dependencies (Sprint 1)

- **Python:** Pinned to **`3.12`** via root `.python-version` and managed by **`uv`** (avoids compatibility issues with system Python `3.14.3` later when adding `dbt-core` / `dagster`).
- **Runtime Dependencies:**
  - `stomp.py` — ActiveMQ STOMP 1.1/1.2 client with heartbeats and SSL/TLS
  - `pydantic` (v2) — TRUST envelope & event validation / data contract
  - `pydantic-settings` — Typed `.env` configuration loader (fail-fast startup)
  - `structlog` — Structured JSON logging with bound context
  - `tenacity` — Exponential backoff + jitter for connection retries
  - `prometheus-client` — Local HTTP `/metrics` endpoint for pipeline observability
- **Dev Dependencies:**
  - `ruff` — Linting and code formatting
  - `mypy` — Static type checking
  - `pytest` — Unit testing against recorded/synthetic STOMP fixtures
  - `pre-commit` — Automated git hooks (wired cleanly for commits)

---

## 3. Planned File Layout & Module Responsibilities

```text
.python-version                         # Pins Python 3.12
.env.example                            # Documented config template (no real secrets)
.pre-commit-config.yaml                 # ruff + mypy hooks
ingestion/
├── pyproject.toml                      # uv project, dependencies, ruff/mypy/pytest config
├── src/rail_ingest/
│   ├── __init__.py
│   ├── config.py                       # pydantic-settings Settings class
│   ├── logging.py                      # structlog JSON processor configuration
│   ├── schemas.py                      # Pydantic v2 models for TRUST envelopes & dead letters
│   ├── metrics.py                      # prometheus-client counters, gauges, histograms
│   ├── recorder.py                     # Thread-safe append-only JSONL fixture writer
│   ├── stomp_client.py                 # stomp.py listener, heartbeat watchdog, tenacity reconnect
│   └── main.py                         # CLI entrypoint, metrics server, graceful SIGINT/SIGTERM
└── tests/
    ├── __init__.py
    ├── test_schemas.py                 # Valid 0001/0002/0003 arrays, bad JSON, missing fields
    └── test_stomp_client.py            # Frame unpacking, dead-letter routing, watchdog & backoff
```

### Module Details
- **`config.py`:** Validates `NR_STOMP_HOST` (default `publicdatafeeds.networkrail.co.uk`), `NR_STOMP_PORT` (`61618`), `NR_STOMP_USERNAME`, `NR_STOMP_PASSWORD`, `NR_STOMP_TOPICS` (default `["/topic/TRAIN_MVT_EF_TOC", "/topic/TRAIN_MVT_XR_TOC"]`), `STOMP_HEARTBEAT_MS` (`10000`), `STOMP_WATCHDOG_TIMEOUT_S` (`60`), `METRICS_PORT` (`9100`), `RECORD_JSONL_PATH` (optional), and `LOG_LEVEL`.
- **`schemas.py`:**
  - `TrustHeader`: `msg_type`, `msg_queue_timestamp`, `source_dev_id`, etc. (extra fields allowed so Network Rail schema additions never break ingestion).
  - `TrustEventEnvelope`: `header` + `body` (`dict[str, Any]` with typed extraction properties for `toc_id`, `train_id`, `loc_stanox`, and `tp_origin_stanox` on `0001` activations).
  - `DeadLetterRecord`: `ingested_at_utc`, `source_topic`, `error_reason`, `raw_payload`.
  - `parse_frame_payload(raw_body, source_topic)` returning `(valid_events, dead_letters)`.
- **`metrics.py`:**
  - `rail_events_received_total{topic, msg_type}` (Counter)
  - `rail_dead_letter_events_total{topic, reason}` (Counter)
  - `rail_stomp_reconnects_total` (Counter)
  - `rail_stomp_connected` (Gauge: `1` / `0`)
  - `rail_last_message_timestamp_seconds` (Gauge)
  - `rail_frame_parse_duration_seconds` (Histogram)
- **`recorder.py`:** Optional append-only `.jsonl` writer wrapping each parsed event (and optional raw frame metadata) with `ingested_at_utc`, flushing cleanly on shutdown so captured data can replay directly into Postgres in Sprint 2.
- **`stomp_client.py`:**
  - `stomp.Connection` configured with STOMP 1.2 heartbeats `(10000, 10000)` and unique subscription IDs per topic.
  - `tenacity` reconnect policy with exponential backoff starting at **15 seconds** minimum (with jitter, capped at 5 minutes).
  - Background **silence watchdog** thread that triggers reconnect if no message or heartbeat is received within `STOMP_WATCHDOG_TIMEOUT_S`.
- **`main.py`:** Starts the Prometheus HTTP server, connects the STOMP client, handles `SIGINT`/`SIGTERM` cleanly (including Windows `Ctrl+C`), and logs periodic health summaries.

---

## 4. Two-Hour Breakdown & Review Checkpoints

| Checkpoint | Est. Time | Work Completed | Review Gate |
| :--- | :--- | :--- | :--- |
| **Checkpoint 1** | ~20 min | Create `.python-version`, `.env.example`, `.pre-commit-config.yaml`, `ingestion/pyproject.toml`, run `uv sync` (Python `3.12` venv) | Review dependency pins and tool configs (`ruff`, `mypy`, `pytest`) |
| **Checkpoint 2** | ~30 min | Implement `config.py`, `logging.py`, `schemas.py` (`0001`/`0002`/`0003` + dead-letter routing), and `tests/test_schemas.py` | Review Pydantic v2 contract design and test coverage |
| **Checkpoint 3** | ~40 min | Implement `metrics.py`, `recorder.py`, `stomp_client.py`, `main.py`, and `tests/test_stomp_client.py` | Review STOMP resilience, watchdog, reconnect backoff & signal handling |
| **Checkpoint 4** | ~30 min | Live smoke test with real Network Rail credentials: verify `EF` & `XR` topics, inspect Farringdon EL events, record 5–15 min `.jsonl` fixture, check `http://localhost:9100/metrics`, verify clean `Ctrl+C` shutdown | Confirm live telemetry quality, Farringdon findings, and decide if TfL API supplement is needed |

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
- Live worker connects cleanly to Network Rail STOMP with zero duplicate-connection kicks.
- Structured JSON logs emit parsed `0001`/`0002`/`0003` events (and cleanly log any dead letters without crashing).
- `http://localhost:9100/metrics` serves populated Prometheus counters and gauges.
- Farringdon Elizabeth line TRUST visibility is verified and documented.
- A 5–15 minute `.jsonl` sample recording is captured locally (gitignored) ready for Sprint 2 Postgres replay testing (and optionally a tiny scrubbed fixture committed under `ingestion/tests/fixtures/`).

---

## 6. Sprint 1 Pitfalls & Operational Guardrails

1. **Single Concurrent Connection Limit:** Network Rail permits only **1 active STOMP connection per account**. Never run two live worker instances with the same credentials.
2. **Minimum 15-Second Reconnect Backoff:** Aggressive retry loops risk temporary IP/account throttling by the ActiveMQ broker. `tenacity` enforces `wait_exponential(min=15, max=300)` + jitter.
3. **JSON Array Frames:** Every TRUST STOMP frame body is a **JSON array** (`list[dict]`), not a single JSON object. `parse_frame_payload()` must unpack arrays and validate each event independently so one bad element doesn't drop the whole batch.
4. **Elizabeth Line Topic & CCOS Visibility:** Confirm during Checkpoint 4 whether `/topic/TRAIN_MVT_XR_TOC` delivers active Elizabeth line services and whether Farringdon appears in TRUST (if not, document fallback options before Sprint 2).
5. **Windows `Ctrl+C` (`SIGINT`) Handling:** `stomp.py` spawns background receiver/heartbeat threads. Use a `threading.Event` stop flag and explicit `conn.disconnect()` + thread join with timeout so `Ctrl+C` exits reliably on Windows PowerShell.
6. **Secrets Hygiene:** Real credentials live only in `.env` (gitignored). Never paste credentials into code, tests, or git commits.
