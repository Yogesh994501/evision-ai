# EVision AI — EV Battery & Charging Intelligence

Real-time EV fleet streaming analytics, battery health estimation, smart tapered charging optimization, predictive maintenance, explainable AI assistant, and industrial dark dashboard built for **Configure 2026 Mobility Hackathon** with **Condense** as the streaming backbone.

## Architecture Overview

```text
condense_apps/evision-ev-simulator  (:8081)  ──► ai-alpha_ev.telemetry.raw
   ▲                                                    │
   │ Authenticated HTTP /control & /status              ▼
   │ (SIMULATOR_CONTROL_URL + Bearer token)   condense_apps/evision-telemetry-validator (:8082)
   │                                            ├── valid ──► ai-alpha_ev.telemetry.processed
   │                                            ├── bad   ──► ai-alpha_ev.telemetry.invalid
   │                                            └── optional ► alerts / maintenance / charging recs
   └─────────── condense_apps/evision-ui-probe (:8083, Expose HTTP(s)) ◄───────────────────┘
```

### Core Modules ([shared/evision_core](file:///C:/Users/yy003/.gemini/antigravity/scratch/evision-ai/shared/evision_core))

* `config.py` — Environment configuration, ACL prefixing (`<username>_`), sanitized URLs, and secret-free summary.
* `models.py` — 14-field EV telemetry contract, units (`%`, `V`, `A`, `C`, `km/h`, `deg`, `kW`, `kWh`), and physical bounds.
* `generator.py` — Correlated 5-vehicle synthetic fleet (`EV_001`–`EV_005`) supporting global `start`/`pause`/`resume`/`stop`/`reset` plus per-vehicle `pause_vehicle`/`resume_vehicle`/`reset_vehicle` and fault scenario injection.
* `streaming.py` — Condense `KafkaTransport` (SASL/SCRAM-SHA-512, producer & consumer exponential-backoff reconnection, non-retriable optional-topic isolation) and hermetic `InMemoryTransport`.
* `validation.py` & `normalization.py` — Strict schema/type/range checks, bounded `DuplicateDetector`, and UTC ISO 8601 standardization.
* `intelligence.py` — Real-time derived metrics, SOH/RUL estimation, non-linear CC-CV tapered charging optimization (respecting configured tariffs, departure hour, and thermal safety gating), 7 fault classes + z-score anomaly detection, alert deduplication, and 0–100 Heuristic Risk Index.
* `assistant.py` — Explainable AI assistant strictly grounded in live telemetry with optional server-side LLM (`gemini`, `openai`, `openai_compatible`) and automatic fallback provenance.
* `dashboard.py` & `ui_template.py` — Self-contained 8-page dark HUD web UI, SSE stream with auto-reconnect/polling fallback, and authenticated HTTP dispatcher (`GET /status`, `POST /control`, `POST /inject-invalid` protected via `CONTROL_API_TOKEN`).
* `processor.py` — Runnable Condense services (`SimulatorService`, `ValidatorService`, `UiMonitoringService`) with authenticated cross-pod HTTP control forwarding and honest connection status tracking.

---

## Environment Variables (`.env.example`)

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `20.219.168.118:9093` | Condense Kafka broker list |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_PLAINTEXT` | Kafka security protocol |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | SASL mechanism |
| `KAFKA_SASL_USERNAME` | `ai-alpha` | Workspace SASL user (`<user>_` ACL prefix enforced) |
| `KAFKA_SASL_PASSWORD` | _(required in `.env` / Condense)_ | Secret credential (never committed or exposed to browser) |
| `TOPIC_RAW` | `ai-alpha_ev.telemetry.raw` | Raw synthetic EV event topic |
| `TOPIC_PROCESSED` | `ai-alpha_ev.telemetry.processed` | Clean validated telemetry (`ai-alpha_ev.telemetry.enriched` if using pre-created topics) |
| `TOPIC_INVALID` | `ai-alpha_ev.telemetry.invalid` | Invalid/malformed DLQ topic (`ai-alpha_ev.telemetry.dlq` if mapped) |
| `TOPIC_ALERTS_WARNING` / `CRITICAL` | `ai-alpha_ev.alerts.warning` / `critical` | Downstream warning/critical alerts |
| `TOPIC_CHARGING_RECS` | `ai-alpha_ev.charging.recommendations` | Downstream charging recommendation events |
| `TOPIC_MAINTENANCE_PRED` | `ai-alpha_ev.maintenance.predictions` | Downstream maintenance predictions |
| `SIMULATOR_CONTROL_URL` | _(empty for unified `--role all`)_ | Simulator base URL (`http://<sim-service>:8081`) when deployed as separate Condense pods |
| `CONTROL_API_TOKEN` | _(optional Bearer / `X-API-Key` secret)_ | Protects simulator `/status`, `/control`, `/inject-invalid` and attaches server-side auth from UI pod |
| `CONTROL_TIMEOUT_SEC` | `4.0` | Cross-service HTTP control timeout |
| `SIM_INTERVAL_MS` / `INJECT_INVALID_EVERY_N` | `2000` / `0` | Generation cadence (ms) & optional periodic invalid injection |
| `SOH_RUL_THRESHOLD_PCT` / `TEMP_WARNING_C` / `TEMP_CRITICAL_C` | `70.0` / `45.0` / `58.0` | Configurable battery degradation & thermal safety limits |
| `TARIFF_OFF_PEAK_RATE` / `STANDARD` / `PEAK` / `CURRENCY` | `0.11` / `0.18` / `0.32` / `USD` | Configurable synthetic utility tariffs |
| `LLM_API_KEY` / `LLM_PROVIDER` / `LLM_MODEL` / `LLM_BASE_URL` / `LLM_TIMEOUT_SEC` | _(empty / `8.0`)_ | Optional server-side LLM enrichment; automatically falls back to deterministic rule engine |
| `SIMULATOR_PORT` / `VALIDATOR_PORT` / `UI_PORT` | `8081` / `8082` / `8083` | HTTP probe, control, and dashboard ports |

---

## Local Running & Condense Deployment

1. **Synchronize Self-Contained Condense Bundles:**
   ```powershell
   python scripts/bundle_condense.py
   ```
   Generates standalone `main.py`, `requirements.txt` (`confluent-kafka>=2.5,<3`), and `Dockerfile` in:
   - `condense_apps/evision-ev-simulator` (Input Connector, `:8081`)
   - `condense_apps/evision-telemetry-validator` (Custom Transform, `:8082`)
   - `condense_apps/evision-ui-probe` (Output Connector with `Expose HTTP(s)`, `:8083`)

2. **Run Unified Local Stack Against Condense Kafka (`http://localhost:8083`):**
   ```powershell
   python main.py --role all
   ```
   Or start the three services individually (`--role simulator`, `--role validator`, `--role ui`) with `SIMULATOR_CONTROL_URL=http://127.0.0.1:8081` and shared `CONTROL_API_TOKEN`.

3. **Run Offline Verification Suite:**
   ```powershell
   python -m pytest -v
   ```

4. **Run Live Condense Kafka End-to-End Test:**
   ```powershell
   $env:RUN_KAFKA_E2E="1"; python -m pytest -v tests/test_condense_live_kafka.py
   ```
   *(If you have not manually created `ai-alpha_ev.telemetry.processed` / `.invalid` in Condense Kafka Portal, also set `TOPIC_PROCESSED=ai-alpha_ev.telemetry.enriched` and `TOPIC_INVALID=ai-alpha_ev.telemetry.dlq`.)*
