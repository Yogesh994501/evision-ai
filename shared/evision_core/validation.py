"""Strict EV telemetry validation, optional cell checks, and duplicate protection."""

from __future__ import annotations

import json
import math
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any

from shared.evision_core.models import (
    FIELD_ALIASES,
    NUMERIC_FIELD_SPECS,
    REQUIRED_FIELDS,
    SCHEMA_VERSION,
    InvalidTelemetryEvent,
    ValidatedTelemetry,
    ValidationResult,
    utc_now_iso,
)


class DuplicateDetector:
    """Bounded LRU detector blocking duplicate event_id or (vehicle_id, timestamp)."""

    def __init__(self, max_entries: int = 10000) -> None:
        self._max_entries = max(100, max_entries)
        self._seen_event_ids: OrderedDict[str, None] = OrderedDict()
        self._seen_vehicle_ts: OrderedDict[tuple[str, str], None] = OrderedDict()

    def _remember(self, store: OrderedDict[Any, None], key: Any) -> bool:
        if key in store:
            store.move_to_end(key)
            return True
        store[key] = None
        if len(store) > self._max_entries:
            store.popitem(last=False)
        return False

    def check_and_record(self, event_id: str, vehicle_id: str, norm_timestamp: str) -> str | None:
        """Return duplicate reason if already seen; otherwise record and return None."""
        if event_id in self._seen_event_ids:
            self._seen_event_ids.move_to_end(event_id)
            return f"Duplicate event_id '{event_id}'"
        vt_key = (vehicle_id, norm_timestamp)
        if vt_key in self._seen_vehicle_ts:
            self._seen_vehicle_ts.move_to_end(vt_key)
            return f"Duplicate telemetry reading for ({vehicle_id}, {norm_timestamp})"
        self._remember(self._seen_event_ids, event_id)
        self._remember(self._seen_vehicle_ts, vt_key)
        return None


def parse_iso8601_utc(value: Any) -> tuple[str | None, str | None]:
    """Validate ISO 8601 datetime string and normalize to UTC Z string."""
    if not isinstance(value, str):
        return None, f"Expected ISO 8601 string, got {type(value).__name__}"
    raw = value.strip()
    if not raw or ("T" not in raw and " " not in raw):
        return None, "Timestamp must be a full ISO 8601 datetime string"
    normalized = f"{raw[:-1]}+00:00" if raw.endswith(("Z", "z")) else raw
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError as exc:
        return None, f"Invalid ISO 8601 timestamp: {exc}"
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z"), None


def _apply_field_aliases(payload: dict[str, Any]) -> dict[str, Any]:
    mapped = dict(payload)
    for src, target in FIELD_ALIASES.items():
        if src in mapped and target not in mapped:
            mapped[target] = mapped[src]
    return mapped


def _validate_numeric(
    field: str, value: Any, low: float, high: float, precision: int
) -> tuple[float | None, dict[str, Any] | None]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None, {
            "field": field,
            "value": value,
            "reason": f"Expected number, got {type(value).__name__}",
        }
    num = float(value)
    if not math.isfinite(num):
        return None, {"field": field, "value": str(value), "reason": "Value must be finite"}
    if num < low or num > high:
        return None, {
            "field": field,
            "value": num,
            "reason": f"Value {num} out of range [{low}, {high}]",
        }
    return round(num, precision), None


def _validate_optional_extensions(
    payload: dict[str, Any], invalid_fields: list[dict[str, Any]]
) -> tuple[bool, str | None, float | None, int | None, list[float] | None]:
    synthetic = True
    if "synthetic" in payload and payload["synthetic"] is not None:
        if not isinstance(payload["synthetic"], bool):
            invalid_fields.append({"field": "synthetic", "value": payload["synthetic"], "reason": "Expected boolean"})
        else:
            synthetic = payload["synthetic"]

    scenario = payload.get("scenario")
    if scenario is not None and not isinstance(scenario, str):
        invalid_fields.append({"field": "scenario", "value": scenario, "reason": "Expected string"})
        scenario = None

    cap_kwh: float | None = None
    if "battery_capacity_kwh" in payload and payload["battery_capacity_kwh"] is not None:
        cap_kwh, err = _validate_numeric("battery_capacity_kwh", payload["battery_capacity_kwh"], 1.0, 500.0, 2)
        if err:
            invalid_fields.append(err)

    cycles: int | None = None
    if "cycle_count" in payload and payload["cycle_count"] is not None:
        cval = payload["cycle_count"]
        if isinstance(cval, bool) or not isinstance(cval, int) or cval < 0 or cval > 20000:
            invalid_fields.append({"field": "cycle_count", "value": cval, "reason": "Expected integer in [0, 20000]"})
        else:
            cycles = cval

    cells: list[float] | None = None
    if "cell_voltages" in payload and payload["cell_voltages"] is not None:
        raw_cells = payload["cell_voltages"]
        if not isinstance(raw_cells, list) or len(raw_cells) == 0:
            invalid_fields.append({"field": "cell_voltages", "value": raw_cells, "reason": "Expected non-empty array of cell voltages"})
        else:
            parsed_cells: list[float] = []
            for idx, cv in enumerate(raw_cells):
                cnum, cerr = _validate_numeric(f"cell_voltages[{idx}]", cv, 1.5, 5.0, 4)
                if cerr:
                    invalid_fields.append(cerr)
                elif cnum is not None:
                    parsed_cells.append(cnum)
            if len(parsed_cells) == len(raw_cells):
                cells = parsed_cells

    return synthetic, scenario, cap_kwh, cycles, cells


def _invalid_result(
    vehicle_id: str | None,
    event_id: str | None,
    timestamp: Any,
    missing_fields: list[str],
    invalid_fields: list[dict[str, Any]],
    raw_payload: Any,
    is_duplicate: bool = False,
    duplicate_reason: str | None = None,
) -> ValidationResult:
    preserved_ts = timestamp if isinstance(timestamp, str) else (None if timestamp is None else str(timestamp))
    return ValidationResult(
        is_valid=False,
        is_duplicate=is_duplicate,
        duplicate_reason=duplicate_reason,
        vehicle_id=vehicle_id,
        event_id=event_id,
        timestamp=preserved_ts,
        validated=None,
        invalid_event=InvalidTelemetryEvent(
            schema_version=SCHEMA_VERSION,
            validation_status="duplicate" if is_duplicate else "invalid",
            vehicle_id=vehicle_id,
            event_id=event_id,
            timestamp=preserved_ts,
            missing_fields=missing_fields,
            invalid_fields=invalid_fields,
            validated_at=utc_now_iso(),
            raw_payload=raw_payload,
        ),
    )


def validate_telemetry(
    raw_input: bytes | str | dict[str, Any],
    dedup: DuplicateDetector | None = None,
) -> ValidationResult:
    """Validate raw telemetry JSON against schema, types, physical bounds, and dedup."""
    if isinstance(raw_input, dict):
        raw_obj: Any = raw_input
    else:
        raw_text = (
            raw_input.decode("utf-8", errors="replace")
            if isinstance(raw_input, (bytes, bytearray))
            else str(raw_input)
        )
        try:
            raw_obj = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            return _invalid_result(
                vehicle_id=None,
                event_id=None,
                timestamp=None,
                missing_fields=list(REQUIRED_FIELDS),
                invalid_fields=[
                    {"field": "__payload__", "value": raw_text[:500], "reason": f"Malformed JSON: {exc.msg}"}
                ],
                raw_payload=raw_text[:2000],
            )

    if not isinstance(raw_obj, dict):
        return _invalid_result(
            vehicle_id=None,
            event_id=None,
            timestamp=None,
            missing_fields=list(REQUIRED_FIELDS),
            invalid_fields=[
                {
                    "field": "__payload__",
                    "value": str(raw_obj)[:500],
                    "reason": f"Expected JSON object, got {type(raw_obj).__name__}",
                }
            ],
            raw_payload=raw_obj,
        )

    payload = _apply_field_aliases(raw_obj)
    raw_vid = payload.get("vehicle_id")
    preserved_vid = raw_vid.strip() if isinstance(raw_vid, str) and raw_vid.strip() else (
        None if raw_vid is None else str(raw_vid)
    )
    raw_eid = payload.get("event_id")
    preserved_eid = raw_eid.strip() if isinstance(raw_eid, str) and raw_eid.strip() else (
        None if raw_eid is None else str(raw_eid)
    )
    preserved_ts = payload.get("timestamp")

    missing_fields: list[str] = []
    invalid_fields: list[dict[str, Any]] = []

    for field in REQUIRED_FIELDS:
        if field not in payload:
            missing_fields.append(field)
        elif payload[field] is None:
            missing_fields.append(field)
            invalid_fields.append({"field": field, "value": None, "reason": "Value is null"})

    if "vehicle_id" in payload and payload["vehicle_id"] is not None:
        if not isinstance(raw_vid, str) or not raw_vid.strip():
            invalid_fields.append(
                {"field": "vehicle_id", "value": raw_vid, "reason": "Expected non-empty string"}
            )

    if "event_id" in payload and payload["event_id"] is not None:
        if not isinstance(raw_eid, str) or not raw_eid.strip():
            invalid_fields.append(
                {"field": "event_id", "value": raw_eid, "reason": "Expected non-empty string"}
            )

    norm_ts: str | None = None
    if "timestamp" in payload and payload["timestamp"] is not None:
        norm_ts, ts_err = parse_iso8601_utc(payload["timestamp"])
        if ts_err:
            invalid_fields.append({"field": "timestamp", "value": payload["timestamp"], "reason": ts_err})

    if "charging_status" in payload and payload["charging_status"] is not None:
        if not isinstance(payload["charging_status"], bool):
            invalid_fields.append(
                {
                    "field": "charging_status",
                    "value": payload["charging_status"],
                    "reason": f"Expected boolean, got {type(payload['charging_status']).__name__}",
                }
            )

    nums: dict[str, float] = {}
    for field, (low, high, precision) in NUMERIC_FIELD_SPECS.items():
        if field in payload and payload[field] is not None:
            num, num_err = _validate_numeric(field, payload[field], low, high, precision)
            if num_err:
                invalid_fields.append(num_err)
            elif num is not None:
                nums[field] = num

    synthetic, scenario, cap_kwh, cycles, cells = _validate_optional_extensions(payload, invalid_fields)

    if missing_fields or invalid_fields:
        return _invalid_result(
            vehicle_id=preserved_vid,
            event_id=preserved_eid,
            timestamp=preserved_ts,
            missing_fields=missing_fields,
            invalid_fields=invalid_fields,
            raw_payload=raw_obj,
        )

    assert preserved_vid is not None and preserved_eid is not None and norm_ts is not None
    if dedup is not None:
        dup_reason = dedup.check_and_record(preserved_eid, preserved_vid, norm_ts)
        if dup_reason is not None:
            return _invalid_result(
                vehicle_id=preserved_vid,
                event_id=preserved_eid,
                timestamp=norm_ts,
                missing_fields=[],
                invalid_fields=[{"field": "event_id", "value": preserved_eid, "reason": dup_reason}],
                raw_payload=raw_obj,
                is_duplicate=True,
                duplicate_reason=dup_reason,
            )

    validated = ValidatedTelemetry(
        vehicle_id=preserved_vid,
        event_id=preserved_eid,
        timestamp=norm_ts,
        soc=nums["soc"],
        soh=nums["soh"],
        voltage=nums["voltage"],
        current=nums["current"],
        temperature=nums["temperature"],
        speed=nums["speed"],
        latitude=nums["latitude"],
        longitude=nums["longitude"],
        charging_status=bool(payload["charging_status"]),
        charging_power=nums["charging_power"],
        energy_consumption=nums["energy_consumption"],
        synthetic=synthetic,
        scenario=scenario,
        battery_capacity_kwh=cap_kwh,
        cycle_count=cycles,
        cell_voltages=cells,
    )
    return ValidationResult(
        is_valid=True,
        is_duplicate=False,
        duplicate_reason=None,
        vehicle_id=preserved_vid,
        event_id=preserved_eid,
        timestamp=norm_ts,
        validated=validated,
        invalid_event=None,
    )
