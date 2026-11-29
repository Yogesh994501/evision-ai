"""Phases 2-9 end-to-end intelligence, scenarios A-F, security, and HTTP API tests."""

from __future__ import annotations

import io
import json
import socket
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import patch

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


def test_simulator_resume_vehicle_pause_and_config_controls() -> None:
    cfg = load_config()
    mem = InMemoryTransport()
    sim = SimulatorService(cfg, mem)

    assert sim.apply_control({"cmd": "pause_vehicle", "vehicle_id": "EV_002"})["ok"]
    sim.run_once()
    emitted_ids = [json.loads(r.value.decode("utf-8"))["vehicle_id"] for r in mem.drain_topic(cfg.topic_raw)]
    assert set(emitted_ids) == {"EV_001", "EV_003", "EV_004", "EV_005"}

    assert sim.apply_control({"cmd": "resume_vehicle", "vehicle_id": "EV_002"})["ok"]
    sim.run_once()
    emitted_ids_2 = [json.loads(r.value.decode("utf-8"))["vehicle_id"] for r in mem.drain_topic(cfg.topic_raw)]
    assert set(emitted_ids_2) == {"EV_001", "EV_002", "EV_003", "EV_004", "EV_005"}

    assert sim.apply_control({"cmd": "stop"})["ok"]
    stopped_resume = sim.apply_control({"cmd": "resume"})
    assert not stopped_resume["ok"]

    assert sim.apply_control({"cmd": "start"})["ok"]
    assert sim.apply_control({"cmd": "pause"})["ok"]
    assert sim.apply_control({"cmd": "resume"})["ok"]
    assert sim.apply_control({"cmd": "configure", "interval_ms": 1250, "inject_invalid_every_n": 1})["ok"]
    stats = sim.run_once()
    assert stats == {"valid_sent": 5, "invalid_sent": 1}


def test_cross_service_remote_simulator_control_auth_timeouts_and_honesty() -> None:
    base_cfg = load_config()
    sim_cfg = type(base_cfg)(**{**base_cfg.__dict__, "control_api_token": "secret-ctrl-token"})
    mem = InMemoryTransport()
    sim = SimulatorService(sim_cfg, mem)
    sim_disp = sim.build_dispatcher()

    # Protected simulator endpoints reject missing or wrong Bearer token cleanly
    code_unauth, _, _ = sim_disp.dispatch_get("/status")
    assert code_unauth == 401
    code_health, _, _ = sim_disp.dispatch_get("/healthz")
    assert code_health == 200
    code_bad_post, _ = sim_disp.dispatch_post(
        "/control", b'{"cmd":"pause"}', headers={"Authorization": "Bearer wrong-token"}
    )
    assert code_bad_post == 401

    # Helper bridging urllib.request.urlopen directly to in-process SimulatorService dispatcher
    class _FakeResp:
        def __init__(self, status: int, body: bytes) -> None:
            self.status = status
            self._body = body

        def read(self) -> bytes:
            return self._body

        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

    def _bridge_urlopen(req: Any, timeout: float = 4.0) -> _FakeResp:
        hdrs = dict(req.header_items())
        method = req.get_method()
        path = "/" + req.full_url.split("/", 3)[-1]
        if method == "GET":
            st, _ct, body = sim_disp.dispatch_get(path, headers=hdrs)
        else:
            st, body = sim_disp.dispatch_post(path, req.data or b"{}", headers=hdrs)
        if st >= 400:
            raise urllib.error.HTTPError(req.full_url, st, "ERR", hdrs, io.BytesIO(body))
        return _FakeResp(st, body)

    # 1. Unconfigured remote UI reports disconnected / 503 honestly
    ui_unconf_cfg = type(base_cfg)(**{**base_cfg.__dict__, "simulator_control_url": "", "control_api_token": ""})
    ui_unconf = UiMonitoringService(ui_unconf_cfg, mem, simulator=None)
    code_503, raw_503 = ui_unconf.build_dispatcher().dispatch_post("/api/simulator/control", b'{"cmd":"pause"}')
    assert code_503 == 503
    assert json.loads(raw_503)["simulator_connection"]["connected"] is False

    # 2. Properly authenticated remote UI forwards control to separate SimulatorService
    ui_cfg = type(base_cfg)(
        **{
            **base_cfg.__dict__,
            "simulator_control_url": "http://sim-pod:8081",
            "control_api_token": "secret-ctrl-token",
        }
    )
    ui_remote = UiMonitoringService(ui_cfg, mem, simulator=None)
    ui_disp = ui_remote.build_dispatcher()

    with patch("urllib.request.urlopen", side_effect=_bridge_urlopen):
        code_st, _ct, raw_st = ui_disp.dispatch_get("/api/simulator/status")
        assert code_st == 200
        st_json = json.loads(raw_st)
        assert st_json["ok"] is True
        assert st_json["simulator_connection"]["mode"] == "remote_http"

        code_p, raw_p = ui_disp.dispatch_post("/api/simulator/control", b'{"cmd":"pause_vehicle","vehicle_id":"EV_003"}')
        assert code_p == 200
        assert json.loads(raw_p)["remote"] is True
        assert "EV_003" in json.loads(raw_p)["status"]["paused_vehicles"]

        _, _, raw_snap = ui_disp.dispatch_get("/api/snapshot")
        assert "secret-ctrl-token" not in raw_snap.decode("utf-8")

    # 3. Wrong token on UI -> forwards real 401 and does not pretend control worked
    bad_ui_cfg = type(ui_cfg)(**{**ui_cfg.__dict__, "control_api_token": "mismatched"})
    bad_ui = UiMonitoringService(bad_ui_cfg, mem, simulator=None)
    with patch("urllib.request.urlopen", side_effect=_bridge_urlopen):
        code_401, raw_401 = bad_ui.build_dispatcher().dispatch_post("/api/simulator/control", b'{"cmd":"start"}')
        assert code_401 == 401
        assert json.loads(raw_401)["ok"] is False

    # 4. Timeout & unreachable simulator pod -> honest 504 / 502 error
    with patch("urllib.request.urlopen", side_effect=TimeoutError("timed out")):
        code_504, raw_504 = ui_disp.dispatch_post("/api/simulator/control", b'{"cmd":"start"}')
        assert code_504 == 504
        assert json.loads(raw_504)["simulator_connection"]["connected"] is False

    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("connection refused")):
        code_502, raw_502 = ui_disp.dispatch_post("/api/simulator/control", b'{"cmd":"start"}')
        assert code_502 == 502
        assert json.loads(raw_502)["simulator_connection"]["connected"] is False


def test_best_effort_optional_topic_isolation_and_consumer_reconnect() -> None:
    from shared.evision_core.streaming import KafkaTransport

    class _TopicPolicyProducer:
        def __init__(self) -> None:
            self._last_err: str | None = None
            self._cb: Any = None

        def produce(self, topic: str, key: Any, value: bytes, on_delivery: Any = None) -> None:
            self._cb = on_delivery
            self._last_err = "Broker: Topic authorization failed (TOPIC_AUTHORIZATION_FAILED)" if "warning" in topic else None

        def flush(self, timeout: float = 10.0) -> int:
            if self._cb is not None:
                self._cb(self._last_err, None)
            return 0

    class _FakeMsg:
        def __init__(self, err: str) -> None:
            self._err = err

        def error(self) -> str:
            return self._err

    class _FlakyConsumer:
        def __init__(self) -> None:
            self.calls = 0

        def subscribe(self, topics: list[str]) -> None:
            return None

        def poll(self, timeout: float = 0.5) -> Any:
            self.calls += 1
            return _FakeMsg("Broker: Transport failure (_TRANSPORT)") if self.calls <= 3 else None

        def commit(self, message: Any = None, asynchronous: bool = False) -> None:
            return None

        def close(self) -> None:
            return None

    class _Factory:
        def __init__(self) -> None:
            self.prod = _TopicPolicyProducer()

        def make_producer(self, _cfg: dict[str, str]) -> Any:
            return self.prod

        def make_consumer(self, _cfg: dict[str, str]) -> Any:
            return _FlakyConsumer()

    cfg = load_config()
    fast_cfg = type(cfg)(**{**cfg.__dict__, "reconnect_base_delay_sec": 0.01, "reconnect_max_delay_sec": 0.02})
    kt = KafkaTransport(fast_cfg, client_factory=_Factory())

    assert kt.produce_bytes(fast_cfg.topic_processed, "EV_001", b"{}") is True
    assert kt.produce_bytes(fast_cfg.topic_alerts_warning, "EV_002", b"{}", best_effort=True) is False
    # Core transport remains healthy and subsequent best-effort calls skip immediately
    assert kt.connection_status == "connected"
    assert fast_cfg.topic_alerts_warning in kt._non_retriable_topics

    kt.subscribe([fast_cfg.topic_raw], "ai-alpha_test")
    before_rc = kt.reconnect_count
    for _ in range(3):
        kt.poll_record(0.01)
    assert kt.reconnect_count == before_rc + 1


def test_charging_departure_standard_rate_and_dynamic_soh_threshold() -> None:
    cfg = load_config()
    mem = InMemoryTransport()
    sim = SimulatorService(cfg, mem)
    val = ValidatorService(cfg, mem, enable_downstream_routing=False)
    ui = UiMonitoringService(cfg, mem, simulator=sim)

    updated = ui.intel.update_controls(
        {
            "target_soc": 90.0,
            "departure_hour": 5,
            "soh_threshold_pct": 75.0,
            "temp_warning_c": 50.0,
            "temp_critical_c": 48.0,  # Should clamp above temp_warning_c
            "tariff": {"off_peak_rate": 0.10, "standard_rate": 0.22, "peak_rate": 0.40},
        }
    )
    assert updated["departure_hour"] == 5
    assert updated["temp_critical_c"] == 52.0
    assert updated["tariff"]["standard_rate"] == 0.22

    _pump_pipeline(sim, val, ui, mem, cfg, ticks=2)
    snap = ui.snapshot()
    ev4 = snap["intelligence"]["vehicles"]["EV_004"]
    ev5 = snap["intelligence"]["vehicles"]["EV_005"]
    # EV_004 SOH (~72.4%) is now below dynamic 75% threshold -> CRITICAL degradation alert
    assert any(f["category"] == "battery_degradation" and f["severity"] == "CRITICAL" for f in ev4["recent_faults"])
    assert "05:00" in ev5["charging_recommendation"]["optimal_window"]
    assert ev5["charging_recommendation"]["estimated_cost_standard"] > ev5["charging_recommendation"]["estimated_cost_off_peak"]


def test_assistant_all_eight_questions_and_llm_fallback_security() -> None:
    cfg = load_config()
    mem = InMemoryTransport()
    sim = SimulatorService(cfg, mem)
    val = ValidatorService(cfg, mem, enable_downstream_routing=False)
    ui = UiMonitoringService(cfg, mem, simulator=sim)
    sim.apply_control({"cmd": "trigger_scenario", "scenario": "overheating", "vehicle_id": "EV_002"})
    _pump_pipeline(sim, val, ui, mem, cfg, ticks=3)

    snap = ui.snapshot(window_minutes=60)["intelligence"]
    mon = ui.monitor.snapshot()
    llm_cfg = type(cfg)(
        **{
            **cfg.__dict__,
            "llm_api_key": "sk-test-never-leak-key-9876",
            "llm_provider": "openai_compatible",
            "llm_base_url": "http://127.0.0.1:9/v1",
            "llm_timeout_sec": 1.0,
        }
    )

    questions = [
        ("Which vehicle has the lowest battery health?", "EV_004"),
        ("Which vehicle needs maintenance first?", "EV_002"),
        ("Why is this battery overheating?", "EV_002"),
        ("Which vehicle should charge first?", "EV_003"),
        ("What is the estimated charging cost?", "USD"),
        ("Which vehicle has the highest risk?", "EV_002"),
        ("How much battery degradation is estimated?", "SOH"),
        ("What is the best charging recommendation?", "EV_003"),
    ]
    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("unreachable")):
        for q_text, expected_substr in questions:
            res = answer_fleet_question(llm_cfg, q_text, snap, mon)
            assert expected_substr in res["answer"], f"Unexpected answer for '{q_text}': {res['answer']}"
            assert res["provenance"]["explanation_mode"] == "deterministic_rule_engine"
            assert res["provenance"]["llm_status"]["fallback_reason"] is not None
            serialized = json.dumps(res)
            assert "sk-test-never-leak-key-9876" not in serialized
