"""Phase 1 foundation verification suite for EVision AI."""

from __future__ import annotations

import importlib.util
import json
import py_compile
import socket
import sys
import urllib.request
from pathlib import Path
from typing import Any

from scripts.bundle_condense import build_bundles
from shared.evision_core.config import apply_acl_prefix, load_config
from shared.evision_core.dashboard import start_probe_server
from shared.evision_core.generator import EVFleetSimulator
from shared.evision_core.models import FIELD_UNITS, REQUIRED_FIELDS
from shared.evision_core.normalization import normalize_telemetry_event
from shared.evision_core.processor import (
    SimulatorService,
    UiMonitoringService,
    ValidatorService,
)
from shared.evision_core.streaming import InMemoryTransport, KafkaTransport
from shared.evision_core.ui_template import build_dashboard_html
from shared.evision_core.validation import DuplicateDetector, validate_telemetry


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_all_python_modules_compile() -> None:
    root = Path(__file__).resolve().parents[1]
    build_bundles()
    py_files = [
        p
        for p in root.rglob("*.py")
        if "__pycache__" not in p.parts and ".pytest_cache" not in p.parts
    ]
    assert len(py_files) >= 15
    for path in py_files:
        py_compile.compile(str(path), doraise=True)


def test_generator_five_scenarios_and_schema_fields() -> None:
    sim = EVFleetSimulator(seed=42)
    batch = sim.step_batch(dt_sec=2.0)
    by_id = {e["vehicle_id"]: e for e in batch}
    assert set(by_id.keys()) == {"EV_001", "EV_002", "EV_003", "EV_004", "EV_005"}

    for event in batch:
        assert set(REQUIRED_FIELDS).issubset(event.keys())
        assert event["synthetic"] is True
        res = validate_telemetry(event)
        assert res.is_valid, f"Unexpected validation failure: {res.invalid_event}"

    assert 20.0 <= by_id["EV_001"]["temperature"] <= 40.0
    assert by_id["EV_002"]["temperature"] >= 45.0
    assert by_id["EV_003"]["soc"] <= 20.0
    assert by_id["EV_004"]["soh"] <= 75.0
    assert by_id["EV_005"]["charging_status"] is True
    assert by_id["EV_005"]["charging_power"] > 0.0


def test_validation_rules_aliases_duplicates_and_normalization() -> None:
    dedup = DuplicateDetector(max_entries=100)
    sim = EVFleetSimulator(seed=7)
    sample = sim.step_batch()[0]

    aliased = dict(sample)
    aliased["SOC"] = aliased.pop("soc")
    aliased["SOH"] = aliased.pop("soh")
    aliased["timestamp"] = "2026-11-28T23:10:00+05:30"
    res = validate_telemetry(aliased, dedup=dedup)
    assert res.is_valid and res.validated is not None
    norm = normalize_telemetry_event(res.validated)
    assert norm["timestamp"] == "2026-11-28T17:40:00.000Z"
    assert norm["units"] == FIELD_UNITS
    assert norm["validation_status"] == "valid"

    dup_by_id = validate_telemetry(aliased, dedup=dedup)
    assert not dup_by_id.is_valid and dup_by_id.is_duplicate

    diff_id_same_utc = dict(sample)
    diff_id_same_utc["event_id"] = "evt-new-unique-999"
    diff_id_same_utc["timestamp"] = "2026-11-28T17:40:00Z"
    dup_by_ts = validate_telemetry(diff_id_same_utc, dedup=dedup)
    assert not dup_by_ts.is_valid and dup_by_ts.is_duplicate

    bad_payload = {
        **sample,
        "event_id": "evt-bad-1",
        "timestamp": "2026-11-28T17:41:00Z",
        "soc": True,
        "soh": 105.0,
        "voltage": -10.0,
        "current": 2500.0,
        "temperature": 210.0,
        "charging_status": "true",
    }
    bad_payload.pop("energy_consumption")
    bad_res = validate_telemetry(bad_payload, dedup=dedup)
    assert not bad_res.is_valid and not bad_res.is_duplicate
    assert bad_res.invalid_event is not None
    err = bad_res.invalid_event.to_dict()
    assert err["vehicle_id"] == sample["vehicle_id"]
    assert err["timestamp"] == "2026-11-28T17:41:00Z"
    assert "energy_consumption" in err["missing_fields"]
    bad_fields = {item["field"] for item in err["invalid_fields"]}
    assert {"soc", "soh", "voltage", "current", "temperature", "charging_status"}.issubset(bad_fields)

    malformed = validate_telemetry(b'{"vehicle_id": "EV_001", "soc": ')
    assert not malformed.is_valid and malformed.invalid_event is not None
    assert malformed.invalid_event.invalid_fields[0]["field"] == "__payload__"


def test_end_to_end_pipeline_monitoring_and_ui_http() -> None:
    cfg = load_config()
    assert apply_acl_prefix("ev.telemetry.raw", "ai-alpha") == "ai-alpha_ev.telemetry.raw"

    transport = InMemoryTransport()
    sim = SimulatorService(cfg, transport)
    val = ValidatorService(cfg, transport, enable_downstream_routing=False)
    ui = UiMonitoringService(cfg, transport, simulator=sim)

    sim.queue_invalid_sample("bad_temperature")
    stats = sim.run_once()
    assert stats == {"valid_sent": 5, "invalid_sent": 1}

    routes = [val.run_once() for _ in range(6)]
    assert routes == ["processed", "processed", "processed", "processed", "processed", "invalid"]

    v_snap = val.monitor.snapshot()
    assert v_snap["connection_status"] == "connected"
    assert v_snap["active_vehicles"] == ["EV_001", "EV_002", "EV_003", "EV_004", "EV_005"]
    assert v_snap["total_received_events"] == 6
    assert v_snap["valid_events"] == 5
    assert v_snap["invalid_events"] == 1
    assert v_snap["last_event_timestamp"] is not None

    val.ensure_subscribed()
    ui.ensure_subscribed()
    for rec in transport.drain_topic(cfg.topic_processed):
        assert ui.ingest_record(rec.topic, rec.value)
    for rec in transport.drain_topic(cfg.topic_invalid):
        assert ui.ingest_record(rec.topic, rec.value)

    ui_snap = ui.snapshot()
    assert ui_snap["valid_events"] == 5
    assert ui_snap["invalid_events"] == 1
    assert ui_snap["active_vehicle_count"] == 5

    dispatcher = ui.build_dispatcher()
    code, ctype, health_raw = dispatcher.dispatch_get("/healthz")
    assert code == 200 and ctype == "application/json"
    assert json.loads(health_raw)["status"] == "ok"

    code, ctype, snap_raw = dispatcher.dispatch_get("/api/snapshot")
    assert code == 200
    body = json.loads(snap_raw)
    assert body["valid_events"] == 5
    assert body["invalid_events"] == 1

    code, ctype, page_raw = dispatcher.dispatch_get("/")
    assert code == 200 and "text/html" in ctype
    page = page_raw.decode("utf-8")
    assert "EVision AI" in page
    assert "AI Assistant" in page


def test_kafka_transport_reconnection_on_broker_drop() -> None:
    class _FlakyProducer:
        def __init__(self, fail_once: bool) -> None:
            self._fail_once = fail_once
            self._cb: Any = None

        def produce(self, topic: str, key: Any, value: bytes, on_delivery: Any = None) -> None:
            self._cb = on_delivery
            if self._fail_once:
                raise RuntimeError("Simulated broker disconnect")

        def flush(self, timeout: float = 10.0) -> int:
            if self._cb is not None:
                self._cb(None, None)
            return 0

    class _DummyConsumer:
        def __init__(self) -> None:
            self.poll_calls = 0

        def subscribe(self, topics: list[str]) -> None:
            return None

        def poll(self, timeout: float = 0.5) -> Any:
            self.poll_calls += 1
            if self.poll_calls == 1:
                raise RuntimeError("Simulated consumer socket reset")
            return None

        def commit(self, message: Any = None, asynchronous: bool = False) -> None:
            return None

        def close(self) -> None:
            return None

    class _Factory:
        def __init__(self) -> None:
            self.prod_count = 0

        def make_producer(self, _cfg: dict[str, str]) -> Any:
            self.prod_count += 1
            return _FlakyProducer(fail_once=(self.prod_count == 1))

        def make_consumer(self, _cfg: dict[str, str]) -> Any:
            return _DummyConsumer()

    cfg = load_config()
    cfg_fast = type(cfg)(**{**cfg.__dict__, "reconnect_base_delay_sec": 0.01, "reconnect_max_delay_sec": 0.02})
    transport = KafkaTransport(cfg_fast, client_factory=_Factory())

    assert transport.produce_bytes("ai-alpha_ev.telemetry.raw", "EV_001", b"{}") is True
    assert transport.connection_status == "connected"
    assert transport.reconnect_count >= 1

    transport.subscribe(["ai-alpha_ev.telemetry.raw"], "ai-alpha_test")
    assert transport.poll_record(0.01) is None
    assert transport.reconnect_count >= 2


def test_self_contained_condense_bundles_run_cleanly() -> None:
    bundle_dirs = build_bundles()
    assert len(bundle_dirs) == 3

    validator_main = Path(bundle_dirs[1]) / "main.py"
    spec = importlib.util.spec_from_file_location("bundled_validator_test", validator_main)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["bundled_validator_test"] = mod
    spec.loader.exec_module(mod)

    cfg = mod.load_config()
    mem = mod.InMemoryTransport()
    sim = mod.SimulatorService(cfg, mem)
    val = mod.ValidatorService(cfg, mem, enable_downstream_routing=False)
    sim.queue_invalid_sample("missing_soc")
    sim.run_once()
    routes = [val.run_once() for _ in range(6)]
    assert routes == ["processed", "processed", "processed", "processed", "processed", "invalid"]
    assert val.monitor.snapshot()["valid_events"] == 5
    assert val.monitor.snapshot()["invalid_events"] == 1
