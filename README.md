# EVision AI — EV Battery & Charging Intelligence

Real-time EV fleet streaming analytics, battery health estimation, smart tapered charging optimization, predictive maintenance, explainable AI assistant, and industrial dark dashboard built for **Configure 2026 Mobility Hackathon**.

## Modular Architecture (`shared/evision_core/`)

* `config.py` — Environment, thresholds, synthetic tariffs, and `ai-alpha_` ACL enforcement (zero leaked secrets)
* `models.py` — 14-field EV telemetry dataclasses, units, and physical plausibility bounds
* `generator.py` — Correlated 5-vehicle synthetic fleet (`EV_001` Healthy, `EV_002` Thermal Stress, `EV_003` Low Battery, `EV_004` Battery Degradation, `EV_005` Fast Charging) + runtime start/pause/stop/reset/scenario controls
* `streaming.py` — Condense `KafkaTransport` with failure handling & exponential reconnection + `InMemoryTransport`
* `validation.py` — Strict schema/type/range checks + bounded `DuplicateDetector` (`event_id` & `(vehicle_id, timestamp)`)
* `normalization.py` — UTC ISO 8601 & unit standardization preserving source values
* `intelligence.py` — Phases 2–5 derived telemetry, SOH/RUL/cell monitoring, CC-CV charging optimizer, and 0–100 risk & alert engine
* `assistant.py` — Phase 7 explainable decision intelligence assistant with strict provenance
* `dashboard.py` & `ui_template.py` — Self-contained 8-page industrial web UI + SSE (`:8083`, no Next.js/Vite)
* `processor.py` — `SimulatorService`, `ValidatorService`, `UiMonitoringService`
* `monitoring.py` — Live connection status, active vehicles, event counts, and timestamps

## Running & Verification

1. Generate self-contained Condense app bundles:
   ```bash
   python scripts/bundle_condense.py
   ```
2. Run offline compilation, unit, security, and Phases 1–9 scenario tests:
   ```bash
   python -m pytest -v
   ```
3. Run the unified Condense streaming stack locally against Kafka (`http://localhost:8083`):
   ```bash
   python main.py --role all
   ```
4. Live Condense Kafka E2E verification (`RUN_KAFKA_E2E=1`):
   ```bash
   RUN_KAFKA_E2E=1 python -m pytest -v tests/test_condense_live_kafka.py
   ```
