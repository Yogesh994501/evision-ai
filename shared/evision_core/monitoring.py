"""Live monitoring state, connection health tracking, and structured logging."""

from __future__ import annotations

import logging
import threading
from collections import deque
from typing import Any

from shared.evision_core.models import utc_now_iso


def configure_logging(level: int = logging.INFO) -> None:
    """Configure uniform structured stdout logging across Phase 1 services."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )


class StreamingMonitor:
    """Thread-safe tracker for stream health, vehicle presence, counts, and timestamps."""

    def __init__(self, service_name: str, max_history: int = 50) -> None:
        self._lock = threading.Lock()
        self._service_name = service_name
        self._ready = False
        self._connection_status = "initializing"
        self._last_error: str | None = None
        self._reconnect_count = 0
        self._total_received_events = 0
        self._valid_events = 0
        self._invalid_events = 0
        self._duplicate_events = 0
        self._delivery_errors = 0
        self._last_event_timestamp: str | None = None
        self._active_vehicles: dict[str, dict[str, Any]] = {}
        self._recent_valid: deque[dict[str, Any]] = deque(maxlen=max_history)
        self._recent_invalid: deque[dict[str, Any]] = deque(maxlen=max_history)

    def set_ready(self, ready: bool) -> None:
        with self._lock:
            self._ready = ready

    def update_connection(
        self, status: str, last_error: str | None = None, reconnect_count: int = 0
    ) -> None:
        with self._lock:
            self._connection_status = status
            self._last_error = last_error
            self._reconnect_count = reconnect_count

    def record_valid(self, event: dict[str, Any]) -> None:
        with self._lock:
            self._total_received_events += 1
            self._valid_events += 1
            vid = event.get("vehicle_id")
            if isinstance(vid, str) and vid:
                self._active_vehicles[vid] = event
            ts = event.get("timestamp")
            if isinstance(ts, str) and ts:
                self._last_event_timestamp = ts
            self._recent_valid.appendleft(event)

    def record_invalid(self, event: dict[str, Any], is_duplicate: bool = False) -> None:
        with self._lock:
            self._total_received_events += 1
            if is_duplicate:
                self._duplicate_events += 1
            else:
                self._invalid_events += 1
            ts = event.get("timestamp") or event.get("validated_at")
            if isinstance(ts, str) and ts:
                self._last_event_timestamp = ts
            self._recent_invalid.appendleft(event)

    def record_published(self, vehicle_id: str | None, timestamp: str | None) -> None:
        """Track simulator emissions when running in producer-only mode."""
        with self._lock:
            self._total_received_events += 1
            self._valid_events += 1
            if isinstance(vehicle_id, str) and vehicle_id:
                self._active_vehicles[vehicle_id] = {"vehicle_id": vehicle_id, "timestamp": timestamp}
            if isinstance(timestamp, str) and timestamp:
                self._last_event_timestamp = timestamp

    def record_delivery_error(self, message: str | None = None) -> None:
        with self._lock:
            self._delivery_errors += 1
            if message:
                self._last_error = message

    def is_ready(self) -> bool:
        with self._lock:
            return self._ready

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            vehicle_ids = sorted(self._active_vehicles.keys())
            return {
                "service": self._service_name,
                "ready": self._ready,
                "generated_at": utc_now_iso(),
                "connection_status": self._connection_status,
                "last_error": self._last_error,
                "reconnect_count": self._reconnect_count,
                "active_vehicles": vehicle_ids,
                "active_vehicle_count": len(vehicle_ids),
                "total_received_events": self._total_received_events,
                "valid_events": self._valid_events,
                "invalid_events": self._invalid_events,
                "duplicate_events": self._duplicate_events,
                "delivery_errors": self._delivery_errors,
                "last_event_timestamp": self._last_event_timestamp,
                "latest_vehicles": dict(self._active_vehicles),
                "recent_valid": list(self._recent_valid),
                "recent_invalid": list(self._recent_invalid),
            }
