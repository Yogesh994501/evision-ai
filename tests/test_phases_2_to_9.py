"""Phases 2-9 end-to-end intelligence, scenarios A-F, security, and HTTP API tests."""

from __future__ import annotations

import json
import socket
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any

from shared.evision_core.assistant import answer_fleet_question
from shared.evision_core.config import load_config
from shared.evision_core.dashboard import start_probe_server
from shared.evision_core.intelligence import (
    IntelligenceEngine,
    estimate_charging_duration_and_cost,
)
from shared.evision_core.processor import (
    SimulatorService,
    UiMonitoringService,
    ValidatorService,
)
from shared.evision_core.streaming import InMemoryTransport
from shared.evision_core.ui_template import build_dashboard_html


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _pump_pipeline(sim: SimulatorService, val: ValidatorService, ui: UiMonitoringService, mem: InMemoryTransport, cfg: Any, ticks: int = 3) -> None:
    for _ in range(ticks):
        sim.run_once()
        while val.run_once() is not None:
            pass
    for rec in mem.drain_topic(cfg.topic_processed):
        ui.ingest_record(rec.topic, rec.value)
    for rec in mem.drain_topic(cfg.topic_invalid):
        ui.ingest_record(rec.topic, rec.value)


def test_scenarios_a_through_f_and_provenance() -> None:
    cfg = load_config()
    mem = InMemoryTransport()
    sim = SimulatorService(cfg, mem)
    val = ValidatorService(cfg, mem, enable_downstream_routing=True)
    ui = UiMonitoringService(cfg, mem, simulator=sim)

    # Run 4 ticks so window slopes & charging integration stabilize
    _pump_pipeline(sim, val, ui, mem, cfg, ticks=4)
    snap = ui.snapshot(window_minutes=15)
    intel = snap["intelligence"]
    vehicles = intel["vehicles"]
    assert set(vehicles.keys()) == {"EV_001", "EV_002", "EV_003", "EV_004", "EV_005"}

    # SCENARIO A: Healthy EV (EV_001)
    ev1 = vehicles["EV_001"]
    assert ev1["battery_health"]["condition_class"] == "Excellent"
    assert ev1["cell_monitoring"]["available"] is True
    assert ev1["cell_monitoring"]["imbalance_status"] == "balanced"
    assert ev1["risk"]["total_risk_score"] < 25.0

    # SCENARIO C: Low Battery (EV_003) — pack telemetry only, zero fabricated cell voltages
    ev3 = vehicles["EV_003"]
    assert ev3["source_telemetry"]["soc"] < 20.0
    assert ev3["cell_monitoring"]["available"] is False
    assert "never fabricated" in ev3["cell_monitoring"]["note"].lower()
    assert ev3["charging_recommendation"]["action"] in ("CHARGE_IMMEDIATELY", "SCHEDULE_OFF_PEAK")

    # SCENARIO D: Degraded Battery (EV_004)
    ev4 = vehicles["EV_004"]
    assert ev4["source_telemetry"]["soh"] < 75.0
    assert ev4["battery_health"]["condition_class"] in ("Degraded", "Critical")
    assert ev4["cell_monitoring"]["available"] is True
    assert ev4["cell_monitoring"]["spread_mv"] >= 50.0
    assert len(intel["maintenance_queue"]) == 5

    # SCENARIO E: Active Charging (EV_005)
    ev5 = vehicles["EV_005"]
    assert ev5["source_telemetry"]["charging_status"] is True
    assert ev5["charging_session"]["status"] == "active"
    assert ev5["charging_session"]["duration_sec"] >= 0.0

    # Tapered non-linear charging check: 80->95 takes longer per %SOC than 20->35
    tariffs = intel["user_controls"]["tariff"]
    low_band = estimate_charging_duration_and_cost(20.0, 35.0, 50.0, 45.0, 30.0, tariffs)
    high_band = estimate_charging_duration_and_cost(80.0, 95.0, 50.0, 45.0, 30.0, tariffs)
    assert high_band["estimated_duration_min"] > low_band["estimated_duration_min"]

    # SCENARIO B: Overheating EV (EV_002 triggered to CRITICAL + charging safety block)
    assert sim.apply_control({"cmd": "trigger_scenario", "scenario": "overheating", "vehicle_id": "EV_002"})["ok"]
    _pump_pipeline(sim, val, ui, mem, cfg, ticks=2)
    snap2 = ui.snapshot(window_minutes=15)
    ev2 = snap2["intelligence"]["vehicles"]["EV_002"]
    assert ev2["source_telemetry"]["temperature"] >= 58.0
    assert ev2["charging_recommendation"]["safe_to_charge"] is False
    assert ev2["charging_recommendation"]["action"] == "HOLD_CHARGING_UNSAFE"
    assert ev2["charging_recommendation"]["recommended_power_kw"] == 0.0

    # Alert routing & acknowledgement/resolution
    crit_msgs = mem.drain_topic(cfg.topic_alerts_critical)
    assert len(crit_msgs) >= 1
    alerts = snap2["intelligence"]["active_alerts"]
    crit_alert = next(a for a in alerts if a["vehicle_id"] == "EV_002" and a["severity"] == "CRITICAL")
    assert ui.intel.acknowledge_alert(crit_alert["alert_id"])
    assert ui.intel.resolve_alert(crit_alert["alert_id"])

    # Repeated fault + z-score + excessive current + voltage drop
    sim.apply_control({"cmd": "trigger_scenario", "scenario": "excessive_current", "vehicle_id": "EV_002"})
    sim.apply_control({"cmd": "trigger_scenario", "scenario": "voltage_drop", "vehicle_id": "EV_004"})
    sim.queue_invalid_sample("bad_timestamp")
    _pump_pipeline(sim, val, ui, mem, cfg, ticks=1)

    snap3 = ui.snapshot()
    assert snap3["invalid_events"] >= 1
    assert any(a["category"] in ("current_anomaly", "voltage_anomaly") for a in snap3["intelligence"]["active_alerts"])


def test_out_of_order_events_bounded_history_and_assistant_provenance() -> None:
    cfg = load_config()
    engine = IntelligenceEngine(cfg, max_history_per_vehicle=30)

    t_now = datetime(2026, 11, 28, 18, 0, 10, tzinfo=timezone.utc)
    t_late = t_now - timedelta(seconds=5)
    for idx, dt in enumerate([t_now, t_late]):
        ev = {
            "vehicle_id": "EV_002",
            "event_id": f"evt-ord-{idx}",
            "timestamp": dt.isoformat().replace("+00:00", "Z"),
            "soc": 60.0 - idx,
            "soh": 90.0,
            "voltage": 370.0,
            "current": -80.0,
            "temperature": 61.0,
            "speed": 70.0,
            "latitude": 12.9,
            "longitude": 77.6,
            "charging_status": False,
            "charging_power": 0.0,
            "energy_consumption": 21.0,
            "synthetic": True,
            "scenario": "thermal_stress",
        }
        out = engine.ingest_processed_event(ev)

    assert out["vehicle_bundle"]["derived"]["data_quality_status"] == "out_of_order_corrected"

    # Bounded memory check: ingest 80 points when max_history=30
    for i in range(80):
        ev = {
            "vehicle_id": "EV_001",
            "event_id": f"evt-bound-{i}",
            "timestamp": (t_now + timedelta(seconds=i + 1)).isoformat().replace("+00:00", "Z"),
            "soc": 80.0 - i * 0.05,
            "soh": 96.0,
            "voltage": 390.0,
            "current": -35.0,
            "temperature": 31.0,
            "speed": 50.0,
            "latitude": 12.9,
            "longitude": 77.6,
            "charging_status": False,
            "charging_power": 0.0,
            "energy_consumption": 15.0,
            "synthetic": True,
            "scenario": "healthy_commuter",
        }
        engine.ingest_processed_event(ev)

    intel_snap = engine.snapshot_for_ui(window_minutes=60)
    assert len(intel_snap["histories"]["EV_001"]) <= 30

    # Phase 7 Assistant tests: empty vs live fleet questions + provenance + zero secrets
    empty_resp = answer_fleet_question(cfg, "Why is EV_002 overheating?", {"vehicles": {}}, {"connection_status": "disconnected"})
    assert "no live vehicle telemetry" in empty_resp["answer"].lower()

    q_overheat = answer_fleet_question(cfg, "Why is EV_002 overheating?", intel_snap, {"connection_status": "connected", "active_vehicles": ["EV_001", "EV_002"]})
    assert "EV_002" in q_overheat["answer"]
    assert "61.0" in q_overheat["answer"]
    assert q_overheat["provenance"]["explanation_mode"] == "deterministic_rule_engine"
    assert q_overheat["structured_recommendation"]["vehicle_id"] == "EV_002"
    assert "measured_telemetry" in q_overheat["provenance"]
    assert "calculated_metrics" in q_overheat["provenance"]


def test_http_ui_controls_and_security_no_secret_exposure() -> None:
    cfg = load_config()
    mem = InMemoryTransport()
    sim = SimulatorService(cfg, mem)
    val = ValidatorService(cfg, mem, enable_downstream_routing=False)
    ui = UiMonitoringService(cfg, mem, simulator=sim)
    _pump_pipeline(sim, val, ui, mem, cfg, ticks=2)

    dispatcher = ui.build_dispatcher()

    # Pause simulator via REST dispatcher
    code, raw_pause = dispatcher.dispatch_post("/api/simulator/control", json.dumps({"cmd": "pause"}).encode("utf-8"))
    assert code == 200
    assert json.loads(raw_pause)["status"]["paused"] is True

    # Update target SOC via REST (prove not hardcoded at 80%)
    code, raw_cfg = dispatcher.dispatch_post(
        "/api/charging/config", json.dumps({"target_soc": 92.0, "max_budget": 20.0}).encode("utf-8")
    )
    assert code == 200
    assert json.loads(raw_cfg)["user_controls"]["target_soc"] == 92.0

    # Assistant API endpoint
    code, raw_ai = dispatcher.dispatch_post(
        "/api/assistant/ask", json.dumps({"question": "Which vehicle has the lowest battery health?"}).encode("utf-8")
    )
    assert code == 200
    assert "EV_004" in json.loads(raw_ai)["answer"]

    # Security check: ensure real Kafka SASL password NEVER leaks in HTTP payloads
    code, _ct, raw_snap = dispatcher.dispatch_get("/api/snapshot?window=15")
    assert code == 200
    snap_text = raw_snap.decode("utf-8")
    if cfg.kafka_sasl_password:
        assert cfg.kafka_sasl_password not in snap_text
    assert "llm_api_key" not in snap_text.lower()
    assert "kafka_sasl_password" not in snap_text.lower()
