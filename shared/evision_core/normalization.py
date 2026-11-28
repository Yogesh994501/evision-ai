"""Data normalization producing canonical processed EV telemetry envelopes."""

from __future__ import annotations

from typing import Any

from shared.evision_core.models import (
    FIELD_UNITS,
    SCHEMA_VERSION,
    ValidatedTelemetry,
    utc_now_iso,
)


def normalize_telemetry_event(validated: ValidatedTelemetry) -> dict[str, Any]:
    """Convert validated telemetry into canonical processed JSON preserving source fields."""
    raw_dict = validated.to_dict()
    return {
        "schema_version": SCHEMA_VERSION,
        "validation_status": "valid",
        **raw_dict,
        "units": dict(FIELD_UNITS),
        "normalized_at": utc_now_iso(),
    }
