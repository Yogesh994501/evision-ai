"""Event processing and runnable Condense service orchestrators (Phases 1-9)."""

from __future__ import annotations

import json
import logging
import queue
import signal
import socket
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler
from typing import Any
from urllib.parse import parse_qs, urlparse

from shared.evision_core.assistant import answer_fleet_question
from shared.evision_core.config import AppConfig, load_config, sanitize_url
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
        self._inject_invalid_every_n = cfg.inject_invalid_every_n
        self._batch_index = 0
        self._invalid_cursor = 0
        self._pending_lock = threading.Lock()
        self._pending_invalid: deque[tuple[str, str]] = deque()

    def queue_invalid_sample(self, case: str = "soc_out_of_range", vehicle_id: str = "EV_001") -> None:
        with self._pending_lock:
            self._pending_invalid.append((case, vehicle_id))

    def full_status(self) -> dict[str, Any]:
        return {
            **self.sim.status(),
            "interval_ms": self._interval_ms,
            "inject_invalid_every_n": self._inject_invalid_every_n,
            "connection_status": self.transport.connection_status,
            "topic_raw": self.cfg.topic_raw,
        }

    def apply_control(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Handle runtime fleet and vehicle-specific simulation control commands."""
        cmd = str(payload.get("cmd", "")).strip()
        vid = payload.get("vehicle_id")
        vid_str = vid.strip() if isinstance(vid, str) and vid.strip() else None

        if cmd == "start":
            self.sim.start()
        elif cmd == "pause":
            self.sim.pause()
        elif cmd == "resume":
            if not self.sim.resume():
                return {"ok": False, "error": "Simulator is stopped; call 'start' before 'resume'."}
        elif cmd == "stop":
            self.sim.stop()
        elif cmd in ("reset_all", "reset"):
            self.sim.reset_all()
        elif cmd == "reset_vehicle":
            if not vid_str or not self.sim.reset_vehicle(vid_str):
                return {"ok": False, "error": f"Unknown vehicle '{vid_str}'"}
        elif cmd == "pause_vehicle":
            if not vid_str or not self.sim.pause_vehicle(vid_str):
                return {"ok": False, "error": f"Unknown vehicle '{vid_str}'"}
        elif cmd == "resume_vehicle":
            if not vid_str or not self.sim.resume_vehicle(vid_str):
                return {"ok": False, "error": f"Unknown vehicle '{vid_str}'"}
        elif cmd in ("set_frequency", "configure"):
            try:
                if "interval_ms" in payload:
                    self._interval_ms = max(250, min(10000, int(payload["interval_ms"])))
                if "inject_invalid_every_n" in payload:
                    self._inject_invalid_every_n = max(0, min(1000, int(payload["inject_invalid_every_n"])))
            except (TypeError, ValueError) as exc:
                return {"ok": False, "error": f"Invalid configuration numeric parameter: {exc}"}
        elif cmd in ("trigger_scenario", "select_scenario"):
            scenario = str(payload.get("scenario", "overheating")).strip()
            if not self.sim.trigger_scenario(scenario, vid_str):
                return {"ok": False, "error": f"Unknown scenario '{scenario}' or vehicle '{vid_str}'"}
        elif cmd == "inject_invalid":
            case = str(payload.get("case", "soc_out_of_range")).strip() or "soc_out_of_range"
            self.queue_invalid_sample(case, vid_str or "EV_001")
        else:
            return {"ok": False, "error": f"Unsupported control command: {cmd}"}

        return {
            "ok": True,
            "command": cmd,
            "status": self.full_status(),
            "interval_ms": self._interval_ms,
        }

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

        due_cases: list[tuple[str, str]] = []
        with self._pending_lock:
            while self._pending_invalid:
                due_cases.append(self._pending_invalid.popleft())

        if events and self._inject_invalid_every_n > 0 and (self._batch_index % self._inject_invalid_every_n == 0):
            due_cases.append((INVALID_SAMPLE_CASES[self._invalid_cursor % len(INVALID_SAMPLE_CASES)], "EV_001"))
            self._invalid_cursor += 1

        for case, target_vid in due_cases:
            vid, bad_bytes = self.sim.build_invalid_sample(case=case, vehicle_id=target_vid)
            if self.transport.produce_bytes(self.cfg.topic_raw, vid, bad_bytes):
                sent_invalid += 1
            else:
                self.monitor.record_delivery_error(self.transport.last_error)

        self._sync_connection()
        return {"valid_sent": sent_valid, "invalid_sent": sent_invalid}

    def build_dispatcher(self) -> HttpDispatcher:
        def _status(_q: dict[str, list[str]]) -> tuple[int, str, bytes]:
            return HTTPStatus.OK, "application/json", json.dumps(
                {"ok": True, "service": "evision-ev-simulator", "status": self.full_status()}
            ).encode("utf-8")

        def _inject(body: bytes) -> tuple[int, dict[str, Any]]:
            case = "soc_out_of_range"
            vid = "EV_001"
            if body:
                try:
                    parsed = json.loads(body.decode("utf-8"))
                    if isinstance(parsed, dict):
                        if parsed.get("case"):
                            case = str(parsed["case"])
                        if parsed.get("vehicle_id"):
                            vid = str(parsed["vehicle_id"])
                except Exception:
                    case = "malformed_json"
            self.queue_invalid_sample(case, vid)
            return HTTPStatus.ACCEPTED, {"ok": True, "queued_invalid_case": case, "vehicle_id": vid}

        def _control(body: bytes) -> tuple[int, dict[str, Any]]:
            try:
                parsed = json.loads(body.decode("utf-8") or "{}")
            except Exception as exc:
                return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
            if not isinstance(parsed, dict):
                return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON object expected"}
            res = self.apply_control(parsed)
            return (HTTPStatus.OK if res["ok"] else HTTPStatus.BAD_REQUEST), res

        return HttpDispatcher(
            self.monitor,
            json_get_routes={"/status": _status},
            json_post_routes={"/inject-invalid": _inject, "/control": _control},
            auth_token=self.cfg.control_api_token,
            protected_paths={"/status", "/inject-invalid", "/control"},
        )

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
        if not self.transport.produce_bytes(topic, key, encoded, best_effort=True):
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
        self._remote_lock = threading.Lock()
        self._remote_status: dict[str, Any] | None = None
        self._remote_conn: dict[str, Any] = {}
        self._remote_checked_at = 0.0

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

    def _remote_headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        if self.cfg.control_api_token:
            headers["Authorization"] = f"Bearer {self.cfg.control_api_token}"
        return headers

    def _probe_remote_simulator(self, force: bool = False) -> tuple[dict[str, Any], dict[str, Any] | None]:
        base_url = self.cfg.simulator_control_url
        sanitized = sanitize_url(base_url)
        now = time.monotonic()
        with self._remote_lock:
            if not force and self._remote_conn and (now - self._remote_checked_at) < 1.5:
                return dict(self._remote_conn), (dict(self._remote_status) if self._remote_status else None)

        started = time.monotonic()
        req = urllib.request.Request(f"{base_url}/status", headers=self._remote_headers(), method="GET")
        connected = False
        last_err: str | None = None
        remote_stat: dict[str, Any] | None = None
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.control_timeout_sec) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if resp.status == 200 and isinstance(data, dict) and data.get("status"):
                    connected = True
                    remote_stat = data["status"]
                else:
                    last_err = f"Unexpected status payload ({resp.status})"
        except urllib.error.HTTPError as exc:
            last_err = f"HTTP {exc.code} from simulator service"
        except (TimeoutError, socket.timeout):
            last_err = f"Simulator status timed out after {self.cfg.control_timeout_sec}s"
        except Exception as exc:
            last_err = f"Simulator service unreachable: {type(exc).__name__}"

        latency_ms = round((time.monotonic() - started) * 1000.0, 1)
        conn_info = {
            "mode": "remote_http",
            "connected": connected,
            "url_configured": True,
            "url": sanitized,
            "auth_configured": bool(self.cfg.control_api_token),
            "latency_ms": latency_ms,
            "last_error": last_err,
            "status_text": "REMOTE SIMULATOR CONNECTED" if connected else "REMOTE SIMULATOR UNREACHABLE",
        }
        with self._remote_lock:
            self._remote_conn = conn_info
            if remote_stat is not None:
                self._remote_status = remote_stat
            self._remote_checked_at = now
        return dict(conn_info), (dict(remote_stat) if remote_stat else self._remote_status)

    def simulator_connection_state(self, force: bool = False) -> dict[str, Any]:
        """Return actual simulator control link status without fabricating health."""
        if self.simulator is not None:
            return {
                "mode": "in_process",
                "connected": True,
                "url_configured": False,
                "url": "in-process",
                "auth_configured": bool(self.cfg.control_api_token),
                "latency_ms": 0.0,
                "last_error": None,
                "status_text": "LOCAL SIMULATOR CONNECTED",
            }
        if self.cfg.simulator_control_url:
            conn_info, _ = self._probe_remote_simulator(force=force)
            return conn_info
        return {
            "mode": "unconfigured_remote",
            "connected": False,
            "url_configured": False,
            "url": "",
            "auth_configured": bool(self.cfg.control_api_token),
            "latency_ms": None,
            "last_error": "SIMULATOR_CONTROL_URL is not configured for remote Condense pod control.",
            "status_text": "REMOTE SIMULATOR UNCONFIGURED",
        }

    def snapshot(self, window_minutes: int = 15) -> dict[str, Any]:
        sim_status: dict[str, Any] | None = None
        if self.simulator is not None:
            sim_status = self.simulator.full_status()
            sim_conn = self.simulator_connection_state()
        elif self.cfg.simulator_control_url:
            sim_conn, sim_status = self._probe_remote_simulator(force=False)
        else:
            sim_conn = self.simulator_connection_state()

        return {
            **self.monitor.snapshot(),
            "intelligence": self.intel.snapshot_for_ui(window_minutes=window_minutes),
            "simulator_status": sim_status,
            "simulator_connection": sim_conn,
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

    def _forward_remote_control(self, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        url = f"{self.cfg.simulator_control_url}/control"
        started = time.monotonic()
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode("utf-8"),
            headers=self._remote_headers(),
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.control_timeout_sec) as resp:
                body = json.loads(resp.read().decode("utf-8"))
                latency_ms = round((time.monotonic() - started) * 1000.0, 1)
                with self._remote_lock:
                    self._remote_checked_at = time.monotonic()
                    self._remote_conn = {
                        "mode": "remote_http",
                        "connected": True,
                        "url_configured": True,
                        "url": sanitize_url(self.cfg.simulator_control_url),
                        "auth_configured": bool(self.cfg.control_api_token),
                        "latency_ms": latency_ms,
                        "last_error": None,
                        "status_text": "REMOTE SIMULATOR CONNECTED",
                    }
                    if isinstance(body, dict) and isinstance(body.get("status"), dict):
                        self._remote_status = body["status"]
                if isinstance(body, dict):
                    body["remote"] = True
                    body["simulator_connection"] = dict(self._remote_conn)
                    return resp.status, body
                return HTTPStatus.BAD_GATEWAY, {"ok": False, "error": "Invalid JSON returned by simulator"}
        except urllib.error.HTTPError as exc:
            err_msg = f"Simulator rejected command ({exc.code})"
            try:
                err_json = json.loads(exc.read().decode("utf-8"))
                if isinstance(err_json, dict) and err_json.get("error"):
                    err_msg = str(err_json["error"])
            except Exception:
                pass
            with self._remote_lock:
                self._remote_conn = {
                    "mode": "remote_http",
                    "connected": exc.code < 500 and exc.code != 401,
                    "url_configured": True,
                    "url": sanitize_url(self.cfg.simulator_control_url),
                    "auth_configured": bool(self.cfg.control_api_token),
                    "latency_ms": round((time.monotonic() - started) * 1000.0, 1),
                    "last_error": err_msg,
                    "status_text": "REMOTE SIMULATOR AUTH/ERROR" if exc.code == 401 else "REMOTE SIMULATOR CONNECTED",
                }
            return exc.code, {"ok": False, "remote": True, "error": err_msg, "simulator_connection": dict(self._remote_conn)}
        except (TimeoutError, socket.timeout):
            err_msg = f"Simulator control timed out after {self.cfg.control_timeout_sec}s"
            with self._remote_lock:
                self._remote_conn = {
                    "mode": "remote_http",
                    "connected": False,
                    "url_configured": True,
                    "url": sanitize_url(self.cfg.simulator_control_url),
                    "auth_configured": bool(self.cfg.control_api_token),
                    "latency_ms": round((time.monotonic() - started) * 1000.0, 1),
                    "last_error": err_msg,
                    "status_text": "REMOTE SIMULATOR UNREACHABLE",
                }
            return HTTPStatus.GATEWAY_TIMEOUT, {"ok": False, "remote": True, "error": err_msg, "simulator_connection": dict(self._remote_conn)}
        except Exception as exc:
            err_msg = f"Simulator service unreachable: {type(exc).__name__}"
            with self._remote_lock:
                self._remote_conn = {
                    "mode": "remote_http",
                    "connected": False,
                    "url_configured": True,
                    "url": sanitize_url(self.cfg.simulator_control_url),
                    "auth_configured": bool(self.cfg.control_api_token),
                    "latency_ms": round((time.monotonic() - started) * 1000.0, 1),
                    "last_error": err_msg,
                    "status_text": "REMOTE SIMULATOR UNREACHABLE",
                }
            return HTTPStatus.BAD_GATEWAY, {"ok": False, "remote": True, "error": err_msg, "simulator_connection": dict(self._remote_conn)}

    def _handle_control(self, body: bytes) -> tuple[int, dict[str, Any]]:
        try:
            payload = json.loads(body.decode("utf-8") or "{}")
        except Exception as exc:
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
        if not isinstance(payload, dict):
            return HTTPStatus.BAD_REQUEST, {"ok": False, "error": "JSON object required"}

        cmd = str(payload.get("cmd", "")).strip()
        vid = payload.get("vehicle_id")

        if self.simulator is not None:
            res = self.simulator.apply_control(payload)
            if res.get("ok"):
                if cmd in ("reset_all", "reset"):
                    self.intel.reset_state(None)
                elif cmd == "reset_vehicle" and isinstance(vid, str):
                    self.intel.reset_state(vid)
                self.hub.broadcast(self.snapshot())
            res["remote"] = False
            res["simulator_connection"] = self.simulator_connection_state()
            return (HTTPStatus.OK if res["ok"] else HTTPStatus.BAD_REQUEST), res

        if self.cfg.simulator_control_url:
            status_code, res = self._forward_remote_control(payload)
            if res.get("ok"):
                if cmd in ("reset_all", "reset"):
                    self.intel.reset_state(None)
                elif cmd == "reset_vehicle" and isinstance(vid, str):
                    self.intel.reset_state(vid)
                self.hub.broadcast(self.snapshot())
            return status_code, res

        conn = self.simulator_connection_state()
        return (
            HTTPStatus.SERVICE_UNAVAILABLE,
            {
                "ok": False,
                "error": conn["last_error"],
                "simulator_connection": conn,
            },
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

        def _serve_sim_status(_q: dict[str, list[str]]) -> tuple[int, str, bytes]:
            snap = self.snapshot()
            payload = {
                "ok": snap["simulator_connection"]["connected"],
                "simulator_connection": snap["simulator_connection"],
                "simulator_status": snap["simulator_status"],
            }
            return HTTPStatus.OK, "application/json", json.dumps(payload).encode("utf-8")

        return HttpDispatcher(
            self.monitor,
            json_get_routes={
                "/": _serve_index,
                "/api/snapshot": _serve_snapshot,
                "/api/simulator/status": _serve_sim_status,
            },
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
            parsed = urlparse(handler.path)
            qs = parse_qs(parsed.query)
            try:
                win = max(1, min(60, int((qs.get("window") or ["15"])[0])))
            except ValueError:
                win = 15
            client_q = self.hub.subscribe()
            handler.send_response(HTTPStatus.OK)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Cache-Control", "no-cache")
            handler.send_header("Connection", "keep-alive")
            handler.end_headers()
            try:
                handler.wfile.write(f"data: {json.dumps(self.snapshot(window_minutes=win))}\n\n".encode("utf-8"))
                handler.wfile.flush()
                while not stop.is_set():
                    try:
                        frame = client_q.get(timeout=5.0)
                        if win != 15:
                            frame = json.dumps(self.snapshot(window_minutes=win))
                        handler.wfile.write(f"data: {frame}\n\n".encode("utf-8"))
                        handler.wfile.flush()
                    except queue.Empty:
                        handler.wfile.write(f"data: {json.dumps(self.snapshot(window_minutes=win))}\n\n".encode("utf-8"))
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
            "EVision AI Dashboard active -> port=%d processed=%s invalid=%s sim_ctrl=%s",
            self.cfg.ui_port,
            self.cfg.topic_processed,
            self.cfg.topic_invalid,
            sanitize_url(self.cfg.simulator_control_url) or ("in-process" if self.simulator else "unset"),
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
