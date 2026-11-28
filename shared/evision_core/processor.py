"""Event processing and runnable Condense service orchestrators (Phases 1-9)."""

from __future__ import annotations

import json
import logging
import queue
import signal
import threading
from collections import deque
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from typing import Any

from shared.evision_core.assistant import answer_fleet_question
from shared.evision_core.config import AppConfig, load_config
from shared.evision_core.dashboard import HttpDispatcher, StreamHub, start_probe_server
from shared.evision_core.generator import EVFleetSimulator, INVALID_SAMPLE_CASES
from shared.evision_core.intelligence import IntelligenceEngine
from shared.evision_core.monitoring import StreamingMonitor, configure_logging
from shared.evision_core.normalization import normalize_telemetry_event
from shared.evision_core.streaming import EventTransport, KafkaTransport
from shared.evision_core.ui_template import build_dashboard_html
from shared.evision_core.validation import DuplicateDetector, validate_telemetry

log = logging.getLogger("evision.processor")


def _install_signal_handlers(stop_event: threading.Event) -> None:
    if threading.current_thread() is not threading.main_thread():
        return

    def _stop(_sig: int, _frame: Any) -> None:
        stop_event.set()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)


class SimulatorService:
    """Continuously generates synthetic 5-vehicle EV telemetry into Condense raw topic."""

    def __init__(
        self,
        cfg: AppConfig,
        transport: EventTransport,
        monitor: StreamingMonitor | None = None,
    ) -> None:
        self.cfg = cfg
        self.transport = transport
        self.monitor = monitor or StreamingMonitor("evision-ev-simulator")
        self.sim = EVFleetSimulator()
        self._interval_ms = cfg.sim_interval_ms
        self._batch_index = 0
        self._invalid_cursor = 0
        self._pending_lock = threading.Lock()
        self._pending_invalid: deque[str] = deque()

    def queue_invalid_sample(self, case: str = "soc_out_of_range") -> None:
        with self._pending_lock:
            self._pending_invalid.append(case)

    def apply_control(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Handle runtime start/pause/stop/frequency/reset/scenario commands safely."""
        cmd = str(payload.get("cmd", "")).strip()
        vid = payload.get("vehicle_id")
        if cmd == "start":
            self.sim.start()
        elif cmd == "pause":
            self.sim.pause()
        elif cmd == "stop":
            self.sim.stop()
        elif cmd == "reset_vehicle" and isinstance(vid, str):
            if not self.sim.reset_vehicle(vid):
                return {"ok": False, "error": f"Unknown vehicle {vid}"}
        elif cmd == "reset_all":
            self.sim.reset_all()
        elif cmd == "set_frequency" and "interval_ms" in payload:
            self._interval_ms = max(250, min(10000, int(payload["interval_ms"])))
        elif cmd == "trigger_scenario":
            scenario = str(payload.get("scenario", "overheating"))
            if not self.sim.trigger_scenario(scenario, vid if isinstance(vid, str) else None):
                return {"ok": False, "error": f"Unknown scenario {scenario}"}
        elif cmd == "inject_invalid":
            case = str(payload.get("case", "soc_out_of_range"))
            self.queue_invalid_sample(case)
        else:
            return {"ok": False, "error": f"Unsupported control command: {cmd}"}
        return {"ok": True, "status": self.sim.status(), "interval_ms": self._interval_ms}

    def _sync_connection(self) -> None:
        self.monitor.update_connection(
            self.transport.connection_status,
            self.transport.last_error,
            self.transport.reconnect_count,
        )

    def run_once(self) -> dict[str, int]:
        sent_valid = 0
        sent_invalid = 0
        events = self.sim.step_batch(dt_sec=self._interval_ms / 1000.0)
        if events:
            self._batch_index += 1

        for event in events:
            raw = json.dumps(event).encode("utf-8")
            if self.transport.produce_bytes(self.cfg.topic_raw, event["vehicle_id"], raw):
                sent_valid += 1
                self.monitor.record_published(event["vehicle_id"], event["timestamp"])
            else:
                self.monitor.record_delivery_error(self.transport.last_error)

        due_cases: list[str] = []
        with self._pending_lock:
            while self._pending_invalid:
                due_cases.append(self._pending_invalid.popleft())

        if events and self.cfg.inject_invalid_every_n > 0 and (self._batch_index % self.cfg.inject_invalid_every_n == 0):
            due_cases.append(INVALID_SAMPLE_CASES[self._invalid_cursor % len(INVALID_SAMPLE_CASES)])
            self._invalid_cursor += 1

        for case in due_cases:
            vid, bad_bytes = self.sim.build_invalid_sample(case=case, vehicle_id="EV_001")
            if self.transport.produce_bytes(self.cfg.topic_raw, vid, bad_bytes):
                sent_invalid += 1
            else:
                self.monitor.record_delivery_error(self.transport.last_error)

        self._sync_connection()
        return {"valid_sent": sent_valid, "invalid_sent": sent_invalid}

    def build_dispatcher(self) -> HttpDispatcher:
        def _inject(body: bytes) -> tuple[int, dict[str, Any]]:
            case = "soc_out_of_range"
            if body:
                try:
                    parsed = json.loads(body.decode("utf-8"))
                    if isinstance(parsed, dict) and parsed.get("case"):
                        case = str(parsed["case"])
                except Exception:
                    case = "malformed_json"
            self.queue_invalid_sample(case)
            return HTTPStatus.ACCEPTED, {"queued_invalid_case": case}

        def _control(body: bytes) -> tuple[int, dict[str, Any]]:
            try:
                parsed = json.loads(body.decode("utf-8") or "{}")
            except Exception as exc:
                return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
            if not isinstance(parsed, dict):
                return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON object expected"}
            res = self.apply_control(parsed)
            return (HTTPStatus.OK if res["ok"] else HTTPStatus.BAD_REQUEST), res

        return HttpDispatcher(self.monitor, json_post_routes={"/inject-invalid": _inject, "/control": _control})

    def run_forever(self, stop_event: threading.Event | None = None) -> None:
        stop = stop_event or threading.Event()
        _install_signal_handlers(stop)
        server = start_probe_server(self.cfg.simulator_port, self.build_dispatcher())
        self.monitor.set_ready(True)
        self._sync_connection()
        log.info(
            "EV 5-vehicle simulator active -> topic=%s interval_ms=%d port=%d",
            self.cfg.topic_raw,
            self._interval_ms,
            self.cfg.simulator_port,
        )
        try:
            while not stop.is_set():
                self.run_once()
                stop.wait(self._interval_ms / 1000.0)
        finally:
            self.monitor.set_ready(False)
            server.shutdown()
            self.transport.close()
            self._sync_connection()


class ValidatorService:
    """Validates, deduplicates, normalizes, runs Phases 2-5 intelligence, and routes outputs."""

    def __init__(
        self,
        cfg: AppConfig,
        transport: EventTransport,
        monitor: StreamingMonitor | None = None,
        enable_downstream_routing: bool = True,
    ) -> None:
        self.cfg = cfg
        self.transport = transport
        self.monitor = monitor or StreamingMonitor("evision-telemetry-validator")
        self.dedup = DuplicateDetector(max_entries=cfg.duplicate_cache_size)
        self.intel = IntelligenceEngine(cfg)
        self.enable_downstream_routing = enable_downstream_routing
        self._subscribed = False

    def ensure_subscribed(self) -> None:
        if not self._subscribed:
            self.transport.subscribe([self.cfg.topic_raw], self.cfg.kafka_consumer_group)
            self._subscribed = True
            self.monitor.set_ready(True)
            self._sync_connection()

    def _sync_connection(self) -> None:
        self.monitor.update_connection(
            self.transport.connection_status,
            self.transport.last_error,
            self.transport.reconnect_count,
        )

    def _best_effort_route(self, topic: str, key: str, payload_dict: dict[str, Any]) -> None:
        encoded = json.dumps(payload_dict).encode("utf-8")
        if not self.transport.produce_bytes(topic, key, encoded):
            log.warning("Optional intelligence topic delivery skipped/failed (%s): %s", topic, self.transport.last_error)

    def process_payload(self, payload: bytes, fallback_key: str | None = None) -> str:
        """Validate one raw event, route processed/invalid, and compute Phase 2-5 alerts."""
        result = validate_telemetry(payload, dedup=self.dedup)
        route_key = result.vehicle_id or fallback_key or "unknown"

        if result.is_valid and result.validated is not None:
            normalized = normalize_telemetry_event(result.validated)
            raw_out = json.dumps(normalized).encode("utf-8")
            if not self.transport.produce_bytes(self.cfg.topic_processed, route_key, raw_out):
                self.monitor.record_delivery_error(self.transport.last_error)
                self._sync_connection()
                return "error"

            self.monitor.record_valid(normalized)
            intel_out = self.intel.ingest_processed_event(normalized)
            if self.enable_downstream_routing:
                for w in intel_out["warning_alerts"]:
                    self._best_effort_route(self.cfg.topic_alerts_warning, route_key, w)
                for c in intel_out["critical_alerts"]:
                    self._best_effort_route(self.cfg.topic_alerts_critical, route_key, c)
                self._best_effort_route(self.cfg.topic_maintenance_pred, route_key, intel_out["maintenance_prediction"])
                self._best_effort_route(self.cfg.topic_charging_recs, route_key, intel_out["charging_recommendation"])

            self._sync_connection()
            return "processed"

        assert result.invalid_event is not None
        invalid_dict = result.invalid_event.to_dict()
        if result.is_duplicate:
            log.info("Duplicate event skipped: %s", result.duplicate_reason)
            self.monitor.record_invalid(invalid_dict, is_duplicate=True)
            self._sync_connection()
            return "duplicate"

        raw_err = json.dumps(invalid_dict).encode("utf-8")
        if not self.transport.produce_bytes(self.cfg.topic_invalid, route_key, raw_err):
            self.monitor.record_delivery_error(self.transport.last_error)
            self._sync_connection()
            return "error"
        self.monitor.record_invalid(invalid_dict, is_duplicate=False)
        self._sync_connection()
        return "invalid"

    def run_once(self, timeout_sec: float = 0.5) -> str | None:
        self.ensure_subscribed()
        rec = self.transport.poll_record(timeout_sec=timeout_sec)
        self._sync_connection()
        if rec is None:
            return None
        route = self.process_payload(rec.value, fallback_key=rec.key)
        if route in ("processed", "invalid", "duplicate"):
            self.transport.commit(rec)
        return route

    def run_forever(self, stop_event: threading.Event | None = None) -> None:
        stop = stop_event or threading.Event()
        _install_signal_handlers(stop)
        server = start_probe_server(self.cfg.validator_port, HttpDispatcher(self.monitor))
        log.info(
            "Telemetry validator + intelligence transform active -> raw=%s processed=%s invalid=%s port=%d",
            self.cfg.topic_raw,
            self.cfg.topic_processed,
            self.cfg.topic_invalid,
            self.cfg.validator_port,
        )
        try:
            while not stop.is_set():
                self.run_once(timeout_sec=0.5)
        finally:
            self.monitor.set_ready(False)
            server.shutdown()
            self.transport.close()
            self._sync_connection()


class UiMonitoringService:
    """In-Condense 8-page industrial HTTP + SSE dashboard consuming processed & invalid Kafka topics."""

    def __init__(
        self,
        cfg: AppConfig,
        transport: EventTransport,
        monitor: StreamingMonitor | None = None,
        simulator: SimulatorService | None = None,
    ) -> None:
        self.cfg = cfg
        self.transport = transport
        self.monitor = monitor or StreamingMonitor("evision-ui-probe")
        self.intel = IntelligenceEngine(cfg)
        self.hub = StreamHub()
        self.simulator = simulator
        self._subscribed = False

    def ensure_subscribed(self) -> None:
        if not self._subscribed:
            self.transport.subscribe(
                [self.cfg.topic_processed, self.cfg.topic_invalid],
                self.cfg.kafka_ui_consumer_group,
            )
            self._subscribed = True
            self.monitor.set_ready(True)
            self._sync_connection()

    def _sync_connection(self) -> None:
        self.monitor.update_connection(
            self.transport.connection_status,
            self.transport.last_error,
            self.transport.reconnect_count,
        )

    def snapshot(self, window_minutes: int = 15) -> dict[str, Any]:
        return {
            **self.monitor.snapshot(),
            "intelligence": self.intel.snapshot_for_ui(window_minutes=window_minutes),
            "simulator_status": self.simulator.sim.status() if self.simulator else None,
            "config_summary": self.cfg.redacted_summary(),
        }

    def ingest_record(self, topic: str, raw_bytes: bytes) -> bool:
        try:
            event = json.loads(raw_bytes.decode("utf-8"))
        except Exception as exc:
            self.monitor.record_delivery_error(f"UI JSON decode error: {exc}")
            return False
        if not isinstance(event, dict):
            return False

        if topic == self.cfg.topic_processed:
            self.monitor.record_valid(event)
            self.intel.ingest_processed_event(event)
        elif topic == self.cfg.topic_invalid:
            self.monitor.record_invalid(event, is_duplicate=(event.get("validation_status") == "duplicate"))
        else:
            return False

        self.hub.broadcast(self.snapshot())
        return True

    def run_once(self, timeout_sec: float = 0.5) -> bool:
        self.ensure_subscribed()
        rec = self.transport.poll_record(timeout_sec=timeout_sec)
        self._sync_connection()
        if rec is None:
            return False
        changed = self.ingest_record(rec.topic, rec.value)
        if changed:
            self.transport.commit(rec)
        return changed

    def _handle_control(self, body: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except Exception as exc:
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
        if not isinstance(payload, dict):
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON object required"}

        cmd = str(payload.get("cmd", ""))
        vid = payload.get("vehicle_id")
        if cmd == "reset_all":
            self.intel.reset_state(None)
        elif cmd == "reset_vehicle" and isinstance(vid, str):
            self.intel.reset_state(vid)

        if self.simulator is not None:
            res = self.simulator.apply_control(payload)
            self.hub.broadcast(self.snapshot())
            return (HTTPStatus.OK if res["ok"] else HTTPStatus.BAD_REQUEST), res

        return (
            HTTPStatus.SERVICE_UNAVAILABLE,
            {"ok": False, "error": "Simulator runs in its own Condense pod; send control POST to simulator endpoint or run unified mode."},
        )

    def _handle_charging_config(self, body: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except Exception as exc:
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
        if not isinstance(payload, dict):
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON object required"}
        controls = self.intel.update_controls(payload)
        self.hub.broadcast(self.snapshot())
        return HTTPStatus.OK, {"ok": True, "user_controls": controls}

    def _handle_alert_action(self, body: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except Exception as exc:
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
        if not isinstance(payload, dict):
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON object required"}
        aid = str(payload.get("alert_id", ""))
        action = str(payload.get("action", ""))
        ok = self.intel.acknowledge_alert(aid) if action == "acknowledge" else (
            self.intel.resolve_alert(aid) if action == "resolve" else False
        )
        if ok:
            self.hub.broadcast(self.snapshot())
        return (HTTPStatus.OK if ok else HTTPStatus.NOT_FOUND), {"ok": ok, "alert_id": aid, "action": action}

    def _handle_assistant(self, body: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except Exception as exc:
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
        if not isinstance(payload, dict) or not str(payload.get("question", "")).strip():
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "Non-empty 'question' field required"}
        resp = answer_fleet_question(
            self.cfg,
            str(payload["question"]),
            self.intel.snapshot_for_ui(window_minutes=60),
            self.monitor.snapshot(),
            context_vehicle_id=payload.get("vehicle_id"),
        )
        return HTTPStatus.OK, resp

    def build_dispatcher(self) -> HttpDispatcher:
        html_bytes = build_dashboard_html().encode("utf-8")

        def _serve_index(_q: dict[str, list[str]]) -> tuple[int, str, bytes]:
            return HTTPStatus.OK, "text/html; charset=utf-8", html_bytes

        def _serve_snapshot(q: dict[str, list[str]]) -> tuple[int, str, bytes]:
            try:
                win = int((q.get("window") or ["15"])[0])
            except ValueError:
                win = 15
            raw = json.dumps(self.snapshot(window_minutes=max(1, min(60, win)))).encode("utf-8")
            return HTTPStatus.OK, "application/json", raw

        return HttpDispatcher(
            self.monitor,
            json_get_routes={"/": _serve_index, "/api/snapshot": _serve_snapshot},
            json_post_routes={
                "/api/simulator/control": self._handle_control,
                "/api/charging/config": self._handle_charging_config,
                "/api/alerts/action": self._handle_alert_action,
                "/api/assistant/ask": self._handle_assistant,
            },
        )

    def run_forever(self, stop_event: threading.Event | None = None) -> None:
        stop = stop_event or threading.Event()
        _install_signal_handlers(stop)

        def _serve_sse(handler: BaseHTTPRequestHandler) -> None:
            client_q = self.hub.subscribe()
            handler.send_response(HTTPStatus.OK)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Cache-Control", "no-cache")
            handler.send_header("Connection", "keep-alive")
            handler.end_headers()
            try:
                handler.wfile.write(f"data: {json.dumps(self.snapshot())}\n\n".encode("utf-8"))
                handler.wfile.flush()
                while not stop.is_set():
                    try:
                        frame = client_q.get(timeout=5.0)
                        handler.wfile.write(f"data: {frame}\n\n".encode("utf-8"))
                        handler.wfile.flush()
                    except queue.Empty:
                        handler.wfile.write(f"data: {json.dumps(self.snapshot())}\n\n".encode("utf-8"))
                        handler.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                self.hub.unsubscribe(client_q)

        server = start_probe_server(
            self.cfg.ui_port,
            self.build_dispatcher(),
            sse_routes={"/api/stream": _serve_sse},
        )
        log.info(
            "EVision AI Dashboard active -> port=%d processed=%s invalid=%s",
            self.cfg.ui_port,
            self.cfg.topic_processed,
            self.cfg.topic_invalid,
        )
        try:
            while not stop.is_set():
                self.run_once(timeout_sec=0.5)
        finally:
            self.monitor.set_ready(False)
            server.shutdown()
            self.transport.close()
            self._sync_connection()


def run_simulator() -> None:
    configure_logging()
    cfg = load_config()
    SimulatorService(cfg, KafkaTransport(cfg)).run_forever()


def run_validator() -> None:
    configure_logging()
    cfg = load_config()
    ValidatorService(cfg, KafkaTransport(cfg)).run_forever()


def run_ui_probe() -> None:
    configure_logging()
    cfg = load_config()
    UiMonitoringService(cfg, KafkaTransport(cfg)).run_forever()
