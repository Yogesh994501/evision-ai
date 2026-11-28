# EVision AI — Technical & Hackathon Submission Documentation

## 1. Project Overview & Problem Statement
Fleet operators and EV owners struggle to interpret raw BMS, charger, and telematics streams before battery thermal stress, cell imbalance, or inefficient fast charging damages packs. **EVision AI** turns continuous EV telemetry into real-time validation, battery health (SOC/SOH/RUL/cell monitoring), tapered CC-CV charging cost optimization, predictive maintenance risk scoring, and explainable AI recommendations powered by **Condense** as the streaming backbone.

## 2. Streaming Architecture & Condense Integration
* **Platform Verified:** Condense Core Release v3.0.0 (`centralindia`, workspace `AI_Alpha`, `Maintainer` role) + Condense-managed Kafka (`20.219.168.118:9093`, `SASL_PLAINTEXT`, `SCRAM-SHA-512`, `ai-alpha_` ACL prefix).
* **Application Artifacts (`condense_apps/`):**
  1. `condense_apps/evision-ev-simulator` (Custom Input Connector, `:8081`) — Continuously generates correlated synthetic 5-vehicle telemetry (`EV_001`–`EV_005`) into `ai-alpha_ev.telemetry.raw`.
  2. `condense_apps/evision-telemetry-validator` (Custom Transform, `:8082`) — Enforces schema, types, physical bounds, and `DuplicateDetector`, routing clean records to `ai-alpha_ev.telemetry.processed` (or existing `ai-alpha_ev.telemetry.enriched` if mapped), invalid records to `ai-alpha_ev.telemetry.invalid` (or `ai-alpha_ev.telemetry.dlq`), and downstream alerts/maintenance/charging recommendations.
  3. `condense_apps/evision-ui-probe` (Custom Output Connector with `Expose HTTP(s)`, `:8083`) — Self-contained 8-page industrial web UI + SSE stream served directly from Python (zero separate Next.js/Vite project), backed strictly by live Kafka streams.

## 3. Data Schema & Units
Every raw telemetry packet carries 14 required fields (`vehicle_id`, `event_id`, `timestamp` UTC ISO 8601, `soc` `%`, `soh` `%`, `voltage` `V`, `current` `A`, `temperature` `°C`, `speed` `km/h`, `latitude` `deg`, `longitude` `deg`, `charging_status` `bool`, `charging_power` `kW`, `energy_consumption` `kWh`) plus explicit `synthetic: true` provenance and optional `cell_voltages` (never fabricated from pack voltage when omitted).

## 4. Intelligence Algorithms & Provenance
* **Battery Health & RUL:** Combines BMS `soh`, rated vs usable capacity, cycle count, and thermal stress into condition classes (`Excellent >=92`, `Good >=85`, `Fair >=78`, `Degraded >=70`, `Critical <70`) and simulated RUL to a configurable threshold (default `70% SOH`) with explicit uncertainty bounds.
* **Smart Charging:** Multi-stage CC-CV tapered charging duration model (`0–65%` constant rate, `65–82%` taper, `82–100%` CV taper) with thermal derating, safety charge blocking when temperature/critical fault limits breach, and user-configurable target SOC + synthetic tariff optimization.
* **Predictive Maintenance & Risk:** Combines deterministic thresholds + rolling baseline statistical z-score anomaly detection across 7 fault categories (`thermal_anomaly`, `voltage_anomaly`, `current_anomaly`, `battery_degradation`, `charging_fault`, `cell_imbalance`, `sensor_data_quality_fault`) into a documented **0–100 Heuristic Risk Index** (distinct from failure probability) and deduplicated `INFO`/`WARNING`/`CRITICAL` alerts.
* **Explainable AI Assistant:** Separates `measured_telemetry`, `calculated_metrics`, `rule_based_recommendations`, `ml_statistical_predictions`, and `deterministic_rule_engine` / optional server-side `llm_assisted` explanations.

## 5. Known Limitations & Hackathon Sandbox Scope
* All vehicle streams and electricity tariff rates are synthetic; no live vehicles or real chargers are controlled.
* Programmatic Kafka `AdminClient.create_topics` returns `TOPIC_AUTHORIZATION_FAILED` under hackathon ACLs; new topic names beyond the 6 pre-created topics (`ai-alpha_ev.telemetry.raw`, `ai-alpha_ev.telemetry.enriched`, `ai-alpha_ev.telemetry.dlq`, `ai-alpha_ev.alerts.battery`, `ai-alpha_ev.charging.recommendations`, `ai-alpha_chargers.status.raw`) must be created via Condense Kafka Portal UI or mapped via `.env` overrides.
* Condense Core v3.0.0 runs inside a private Kubernetes cluster without native SPA dashboard hosting; external browser reachability of `Expose HTTP(s)` containers in `AI_Alpha` must be confirmed after publishing in Condense UI.
