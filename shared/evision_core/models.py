"""EV telemetry data models, units, bounds, and Phase 1-5 contract structures."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any

SCHEMA_VERSION = "evision.telemetry.v1"

FIELD_UNITS: dict[str, str] = {
    "soc": "%",
    "soh": "%",
    "voltage": "V",
    "current": "A",
    "temperature": "C",
    "speed": "km/h",
    "latitude": "deg",
    "longitude": "deg",
    "charging_power": "kW",
    "energy_consumption": "kWh",
}

FIELD_ALIASES: dict[str, str] = {
    "SOC": "soc",
    "SOH": "soh",
}

REQUIRED_FIELDS: tuple[str, ...] = (
    "vehicle_id",
    "event_id",
    "timestamp",
    "soc",
    "soh",
    "voltage",
    "current",
    "temperature",
    "speed",
    "latitude",
    "longitude",
    "charging_status",
    "charging_power",
    "energy_consumption",
)

# Physical bounds: (min_inclusive, max_inclusive, decimal_precision)
NUMERIC_FIELD_SPECS: dict[str, tuple[float, float, int]] = {
    "soc": (0.0, 100.0, 2),
    "soh": (0.0, 100.0, 2),
    "voltage": (0.0, 1000.0, 2),
    "current": (-1500.0, 1500.0, 2),
    "temperature": (-40.0, 150.0, 2),
    "speed": (0.0, 350.0, 2),
    "latitude": (-90.0, 90.0, 6),
    "longitude": (-180.0, 180.0, 6),
    "charging_power": (0.0, 500.0, 2),
    "energy_consumption": (0.0, 100000.0, 3),
}


def utc_now_iso() -> str:
    """Return current UTC datetime formatted as canonical ISO 8601 Z string."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class ValidatedTelemetry:
    """Validated required telemetry plus optional synthetic sensor extensions."""

    vehicle_id: str
    event_id: str
    timestamp: str
    soc: float
    soh: float
    voltage: float
    current: float
    temperature: float
    speed: float
    latitude: float
    longitude: float
    charging_status: bool
    charging_power: float
    energy_consumption: float
    synthetic: bool = True
    scenario: str | None = None
    battery_capacity_kwh: float | None = None
    cycle_count: int | None = None
    cell_voltages: list[float] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class InvalidTelemetryEvent:
    """Structured diagnostic payload for malformed, incomplete, or out-of-range events."""

    schema_version: str
    validation_status: str
    vehicle_id: str | None
    event_id: str | None
    timestamp: str | None
    missing_fields: list[str]
    invalid_fields: list[dict[str, Any]]
    validated_at: str
    raw_payload: Any

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ValidationResult:
    """Outcome emitted by telemetry validation prior to normalization/routing."""

    is_valid: bool
    is_duplicate: bool
    duplicate_reason: str | None
    vehicle_id: str | None
    event_id: str | None
    timestamp: str | None
    validated: ValidatedTelemetry | None
    invalid_event: InvalidTelemetryEvent | None
