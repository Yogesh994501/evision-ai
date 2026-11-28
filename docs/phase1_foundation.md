# EVision AI — Phase 1 Foundation Reference

## 1. Condense Environment Inspection Findings

* **Workspace:** Existing `AI_Alpha` workspace on **Condense Core Release v3.0.0 (`centralindia`)** with `Maintainer` role (authorized to build, publish, and deploy Applications & Library connectors; 5-draft workspace ceiling).
* **Kafka Core (`20.219.168.118:9093`, `SASL_PLAINTEXT`, `SCRAM-SHA-512`):** 2 brokers live; `ai-alpha_` prefix ACL enforced across all topics and consumer groups.
* **Built-in Simulator Assessment:** Condense's stock `Data Simulator` UI supports 5 profiles (`Industrial`, `Soil Sensor`, `Telematics`, `Wearable`, `Credit Card`) and does not emit the 14 EV telemetry fields or `EV_001`–`EV_003` profiles. Built cleanly as a Condense **Custom Input Connector** (`evision-ev-simulator`).
* **Native Frontend Capabilities inside Condense:** Condense Core v3.0.0 is a Kafka streaming backbone and does **not** include a custom UI builder or React/SPA dashboard framework. Built-in UI panels cover only Pipelines, Observability metrics, Logs, and Kafka Messages/Testers. Accordingly, EVision AI includes **no** external Next.js/Vite app and instead packages `evision-ui-probe` — a lightweight pure-Python HTTP + SSE live monitor deployable as a Condense **Custom Output Connector** with `Expose HTTP(s)` to verify in-cluster UI exposure.

## 2. Streaming Architecture & Topic Contract

```text
condense_apps/evision-ev-simulator  (Custom Input Connector, :8081)
   └─► ai-alpha_ev.telemetry.raw
         └─► condense_apps/evision-telemetry-validator  (Custom Transform, :8082)
               ├── valid ──► ai-alpha_ev.telemetry.processed
               └── bad   ──► ai-alpha_ev.telemetry.invalid
                     └── both ──► condense_apps/evision-ui-probe (Custom Output Connector, :8083)
```
