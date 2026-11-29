"""Self-contained Condense deployment bundle generated from shared/evision_core."""
from __future__ import annotations

# --- config.py ---
"""Environment, topic, threshold, tariff, and security configuration for EVision AI."""


import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse


def _read_dotenv(dotenv_path: Path) -> dict[str, str]:
    """Parse key=value pairs from a local .env file without mutating OS env vars."""
    if not dotenv_path.is_file():
        return {}
    values: dict[str, str] = {}
    for raw_line in dotenv_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        values[key.strip()] = val.strip().strip('"').strip("'")
    return values


def apply_acl_prefix(identifier: str, sasl_username: str) -> str:
    """Enforce Condense Hackathon `<username>_` ACL prefix on topics and consumer groups."""
    clean = identifier.strip()
    if not sasl_username or not clean:
        return clean
    prefix = f"{sasl_username}_"
    return clean if clean.startswith(prefix) else f"{prefix}{clean}"


def sanitize_url(url: str) -> str:
    """Strip any userinfo/query secrets from a service URL for safe UI/log display."""
    raw = url.strip()
    if not raw:
        return ""
    parsed = urlparse(raw)
    if not parsed.scheme or not parsed.netloc:
        return raw.split("?", 1)[0]
    host_port = parsed.hostname or ""
    if parsed.port:
        host_port = f"{host_port}:{parsed.port}"
    path = parsed.path.rstrip("/")
    return f"{parsed.scheme}://{host_port}{path}"


def _default_dotenv_path() -> Path:
    """Locate nearest .env file upward without failing at container root."""
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / ".env"
        if candidate.is_file():
            return candidate
    return here.parent / ".env"


@dataclass(frozen=True)
class AppConfig:
    """Immutable configuration across Phases 1-9 (secrets redacted in snapshots)."""

    kafka_bootstrap_servers: str
    kafka_security_protocol: str
    kafka_sasl_mechanism: str
    kafka_sasl_username: str
    kafka_sasl_password: str
    kafka_consumer_group: str
    kafka_intel_consumer_group: str
    kafka_ui_consumer_group: str
    kafka_auto_offset_reset: str
    topic_raw: str
    topic_processed: str
    topic_invalid: str
    topic_enriched: str
    topic_alerts_warning: str
    topic_alerts_critical: str
    topic_charging_recs: str
    topic_maintenance_pred: str
    sim_interval_ms: int
    inject_invalid_every_n: int
    duplicate_cache_size: int
    reconnect_base_delay_sec: float
    reconnect_max_delay_sec: float
    soh_rul_threshold_pct: float
    temp_warning_c: float
    temp_critical_c: float
    cell_imbalance_warn_v: float
    cell_imbalance_crit_v: float
    tariff_off_peak_rate: float
    tariff_standard_rate: float
    tariff_peak_rate: float
    tariff_currency: str
    llm_api_key: str
    llm_provider: str
    llm_model: str
    simulator_port: int
    validator_port: int
    ui_port: int
    simulator_control_url: str = ""
    control_api_token: str = ""
    control_timeout_sec: float = 4.0
    llm_base_url: str = ""
    llm_timeout_sec: float = 8.0

    def base_kafka_config(self) -> dict[str, str]:
        """Build base confluent-kafka client settings without logging secrets."""
        cfg: dict[str, str] = {"bootstrap.servers": self.kafka_bootstrap_servers}
        proto = self.kafka_security_protocol.upper()
        if proto and proto != "PLAINTEXT":
            cfg["security.protocol"] = self.kafka_security_protocol
        if "SASL" in proto:
            cfg["sasl.mechanism"] = self.kafka_sasl_mechanism
            cfg["sasl.username"] = self.kafka_sasl_username
            cfg["sasl.password"] = self.kafka_sasl_password
        return cfg

    def redacted_summary(self) -> dict[str, str | float | int | bool]:
        """Safe configuration view for UI/Settings without exposing credentials."""
        return {
            "kafka_bootstrap_servers": self.kafka_bootstrap_servers,
            "kafka_security_protocol": self.kafka_security_protocol,
            "kafka_sasl_mechanism": self.kafka_sasl_mechanism,
            "kafka_sasl_username": self.kafka_sasl_username,
            "kafka_credentials_configured": bool(self.kafka_sasl_password),
            "simulator_control_url": sanitize_url(self.simulator_control_url) or "in-process / unset",
            "control_auth_configured": bool(self.control_api_token),
            "control_timeout_sec": self.control_timeout_sec,
            "llm_configured": bool(self.llm_api_key),
            "llm_provider": self.llm_provider if self.llm_api_key else "deterministic_rule_engine",
            "llm_model": self.llm_model if self.llm_api_key else "rule_engine_v1",
            "topic_raw": self.topic_raw,
            "topic_processed": self.topic_processed,
            "topic_invalid": self.topic_invalid,
            "topic_enriched": self.topic_enriched,
            "topic_alerts_warning": self.topic_alerts_warning,
            "topic_alerts_critical": self.topic_alerts_critical,
            "topic_charging_recs": self.topic_charging_recs,
            "topic_maintenance_pred": self.topic_maintenance_pred,
        }


def _detect_llm_provider(explicit: str, key: str, gemini_key: str, openai_key: str, base_url: str) -> str:
    if explicit:
        return explicit.lower()
    if gemini_key or key.startswith("AIza"):
        return "gemini"
    if openai_key or key.startswith("sk-"):
        return "openai"
    if base_url:
        return "openai_compatible"
    return "openai_compatible" if key else "deterministic_rule_engine"


def load_config(env_file: str | Path | None = None) -> AppConfig:
    """Load configuration from environment variables with optional local .env fallback."""
    dotenv_path = Path(env_file) if env_file else _default_dotenv_path()
    file_vars = _read_dotenv(dotenv_path)

    def get(key: str, default: str = "") -> str:
        return os.environ.get(key, file_vars.get(key, default)).strip()

    user = get("KAFKA_SASL_USERNAME", "ai-alpha")
    gemini_key = get("GEMINI_API_KEY") or get("GOOGLE_API_KEY")
    openai_key = get("OPENAI_API_KEY")
    llm_key = get("LLM_API_KEY") or openai_key or gemini_key
    llm_base_url = get("LLM_BASE_URL")
    llm_provider = _detect_llm_provider(get("LLM_PROVIDER"), llm_key, gemini_key, openai_key, llm_base_url)

    return AppConfig(
        kafka_bootstrap_servers=get("KAFKA_BOOTSTRAP_SERVERS", "20.219.168.118:9093"),
        kafka_security_protocol=get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        kafka_sasl_mechanism=get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        kafka_sasl_username=user,
        kafka_sasl_password=get("KAFKA_SASL_PASSWORD", ""),
        kafka_consumer_group=apply_acl_prefix(get("KAFKA_CONSUMER_GROUP", "ai-alpha_evision-validator"), user),
        kafka_intel_consumer_group=apply_acl_prefix(get("KAFKA_INTEL_CONSUMER_GROUP", "ai-alpha_evision-intel"), user),
        kafka_ui_consumer_group=apply_acl_prefix(get("KAFKA_UI_CONSUMER_GROUP", "ai-alpha_evision-ui"), user),
        kafka_auto_offset_reset=get("KAFKA_AUTO_OFFSET_RESET", "latest"),
        topic_raw=apply_acl_prefix(get("TOPIC_RAW", "ai-alpha_ev.telemetry.raw"), user),
        topic_processed=apply_acl_prefix(get("TOPIC_PROCESSED", "ai-alpha_ev.telemetry.processed"), user),
        topic_invalid=apply_acl_prefix(get("TOPIC_INVALID", "ai-alpha_ev.telemetry.invalid"), user),
        topic_enriched=apply_acl_prefix(get("TOPIC_ENRICHED", "ai-alpha_ev.telemetry.enriched"), user),
        topic_alerts_warning=apply_acl_prefix(get("TOPIC_ALERTS_WARNING", "ai-alpha_ev.alerts.warning"), user),
        topic_alerts_critical=apply_acl_prefix(get("TOPIC_ALERTS_CRITICAL", "ai-alpha_ev.alerts.critical"), user),
        topic_charging_recs=apply_acl_prefix(get("TOPIC_CHARGING_RECS", "ai-alpha_ev.charging.recommendations"), user),
        topic_maintenance_pred=apply_acl_prefix(get("TOPIC_MAINTENANCE_PRED", "ai-alpha_ev.maintenance.predictions"), user),
        sim_interval_ms=max(250, int(get("SIM_INTERVAL_MS", "2000"))),
        inject_invalid_every_n=max(0, int(get("INJECT_INVALID_EVERY_N", "0"))),
        duplicate_cache_size=max(100, int(get("DUPLICATE_CACHE_SIZE", "10000"))),
        reconnect_base_delay_sec=max(0.05, float(get("RECONNECT_BASE_DELAY_SEC", "0.5"))),
        reconnect_max_delay_sec=max(0.2, float(get("RECONNECT_MAX_DELAY_SEC", "8.0"))),
        soh_rul_threshold_pct=float(get("SOH_RUL_THRESHOLD_PCT", "70.0")),
        temp_warning_c=float(get("TEMP_WARNING_C", "45.0")),
        temp_critical_c=float(get("TEMP_CRITICAL_C", "58.0")),
        cell_imbalance_warn_v=float(get("CELL_IMBALANCE_WARN_V", "0.05")),
        cell_imbalance_crit_v=float(get("CELL_IMBALANCE_CRIT_V", "0.10")),
        tariff_off_peak_rate=float(get("TARIFF_OFF_PEAK_RATE", "0.11")),
        tariff_standard_rate=float(get("TARIFF_STANDARD_RATE", "0.18")),
        tariff_peak_rate=float(get("TARIFF_PEAK_RATE", "0.32")),
        tariff_currency=get("TARIFF_CURRENCY", "USD"),
        llm_api_key=llm_key,
        llm_provider=llm_provider,
        llm_model=get("LLM_MODEL", "gemini-2.0-flash" if llm_provider == "gemini" else "gpt-4o-mini"),
        simulator_port=int(get("SIMULATOR_PORT", "8081")),
        validator_port=int(get("VALIDATOR_PORT", "8082")),
        ui_port=int(get("UI_PORT", "8083")),
        simulator_control_url=get("SIMULATOR_CONTROL_URL", "").rstrip("/"),
        control_api_token=get("CONTROL_API_TOKEN", ""),
        control_timeout_sec=max(0.5, float(get("CONTROL_TIMEOUT_SEC", "4.0"))),
        llm_base_url=llm_base_url.rstrip("/"),
        llm_timeout_sec=max(1.0, float(get("LLM_TIMEOUT_SEC", "8.0"))),
    )

# --- models.py ---
"""EV telemetry data models, units, bounds, and Phase 1-5 contract structures."""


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

# --- generator.py ---
"""Synthetic 5-vehicle physics-correlated EV telemetry generator (Phases 1-9)."""


import copy
import json
import math
import random
import threading
import uuid
from dataclasses import dataclass
from typing import Any



@dataclass
class VehicleState:
    """Independent physical state for one synthetic EV."""

    vehicle_id: str
    profile_name: str
    scenario: str
    rated_capacity_kwh: float
    internal_resistance_ohm: float
    cycle_count: int
    has_cell_sensors: bool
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
    heading_deg: float
    cell_imbalance_v: float
    paused: bool = False


INVALID_SAMPLE_CASES: tuple[str, ...] = (
    "missing_soc",
    "missing_event_id",
    "bad_type_charging_status",
    "soc_out_of_range",
    "soh_out_of_range",
    "bad_temperature",
    "bad_timestamp",
    "malformed_json",
)


def _initial_fleet() -> list[VehicleState]:
    """Create baseline 5-vehicle synthetic EV fleet per Phase 2 specification."""
    return [
        VehicleState(
            vehicle_id="EV_001",
            profile_name="Healthy Commuter",
            scenario="healthy_commuter",
            rated_capacity_kwh=50.0,
            internal_resistance_ohm=0.055,
            cycle_count=210,
            has_cell_sensors=True,
            soc=79.5,
            soh=96.5,
            voltage=390.4,
            current=-38.0,
            temperature=30.2,
            speed=54.0,
            latitude=12.9716,
            longitude=77.5946,
            charging_status=False,
            charging_power=0.0,
            energy_consumption=14.8,
            heading_deg=42.0,
            cell_imbalance_v=0.012,
        ),
        VehicleState(
            vehicle_id="EV_002",
            profile_name="Thermal Stress",
            scenario="thermal_stress",
            rated_capacity_kwh=50.0,
            internal_resistance_ohm=0.072,
            cycle_count=490,
            has_cell_sensors=True,
            soc=58.0,
            soh=90.2,
            voltage=370.8,
            current=-82.0,
            temperature=47.5,
            speed=78.0,
            latitude=12.9352,
            longitude=77.6245,
            charging_status=False,
            charging_power=0.0,
            energy_consumption=21.2,
            heading_deg=118.0,
            cell_imbalance_v=0.028,
        ),
        VehicleState(
            vehicle_id="EV_003",
            profile_name="Low Battery",
            scenario="low_battery",
            rated_capacity_kwh=45.0,
            internal_resistance_ohm=0.064,
            cycle_count=340,
            has_cell_sensors=False,  # Intentionally pack-level telemetry only (no fabricated cells)
            soc=15.8,
            soh=93.4,
            voltage=334.2,
            current=-34.0,
            temperature=33.8,
            speed=41.0,
            latitude=12.9981,
            longitude=77.5502,
            charging_status=False,
            charging_power=0.0,
            energy_consumption=16.4,
            heading_deg=210.0,
            cell_imbalance_v=0.015,
        ),
        VehicleState(
            vehicle_id="EV_004",
            profile_name="Battery Degradation",
            scenario="battery_degradation",
            rated_capacity_kwh=50.0,
            internal_resistance_ohm=0.118,
            cycle_count=1280,
            has_cell_sensors=True,
            soc=63.0,
            soh=72.4,
            voltage=368.5,
            current=-58.0,
            temperature=40.6,
            speed=58.0,
            latitude=12.9616,
            longitude=77.6387,
            charging_status=False,
            charging_power=0.0,
            energy_consumption=23.6,
            heading_deg=305.0,
            cell_imbalance_v=0.088,
        ),
        VehicleState(
            vehicle_id="EV_005",
            profile_name="Charging Vehicle",
            scenario="charging_vehicle",
            rated_capacity_kwh=60.0,
            internal_resistance_ohm=0.052,
            cycle_count=165,
            has_cell_sensors=False,  # Intentionally pack-level only during charger handoff
            soc=31.0,
            soh=97.8,
            voltage=357.5,
            current=108.0,
            temperature=36.2,
            speed=0.0,
            latitude=13.0358,
            longitude=77.5970,
            charging_status=True,
            charging_power=38.6,
            energy_consumption=15.4,
            heading_deg=0.0,
            cell_imbalance_v=0.010,
        ),
    ]


class EVFleetSimulator:
    """Physics-correlated synthetic 5-vehicle fleet simulator with runtime controls."""

    def __init__(self, seed: int = 2026) -> None:
        self._lock = threading.Lock()
        self._rng = random.Random(seed)
        self._tick_count = 0
        self._running = True
        self._paused = False
        self._vehicles: dict[str, VehicleState] = {v.vehicle_id: v for v in _initial_fleet()}

    @property
    def vehicle_ids(self) -> list[str]:
        with self._lock:
            return sorted(self._vehicles.keys())

    def status(self) -> dict[str, Any]:
        with self._lock:
            paused_vehicles = sorted(v.vehicle_id for v in self._vehicles.values() if v.paused)
            return {
                "running": self._running,
                "paused": self._paused,
                "tick_count": self._tick_count,
                "vehicle_ids": sorted(self._vehicles.keys()),
                "paused_vehicles": paused_vehicles,
                "vehicle_scenarios": {vid: v.scenario for vid, v in sorted(self._vehicles.items())},
            }

    def start(self) -> None:
        with self._lock:
            self._running = True
            self._paused = False

    def pause(self) -> None:
        with self._lock:
            self._paused = True

    def resume(self) -> bool:
        """Resume paused generator without resetting vehicle telemetry state."""
        with self._lock:
            if not self._running:
                return False
            self._paused = False
            return True

    def stop(self) -> None:
        with self._lock:
            self._running = False
            self._paused = False

    def pause_vehicle(self, vehicle_id: str) -> bool:
        with self._lock:
            v = self._vehicles.get(vehicle_id)
            if v is None:
                return False
            v.paused = True
            return True

    def resume_vehicle(self, vehicle_id: str) -> bool:
        with self._lock:
            v = self._vehicles.get(vehicle_id)
            if v is None:
                return False
            v.paused = False
            return True

    def reset_vehicle(self, vehicle_id: str) -> bool:
        with self._lock:
            defaults = {v.vehicle_id: v for v in _initial_fleet()}
            if vehicle_id not in defaults:
                return False
            self._vehicles[vehicle_id] = defaults[vehicle_id]
            return True

    def reset_all(self) -> None:
        with self._lock:
            self._vehicles = {v.vehicle_id: v for v in _initial_fleet()}
            self._tick_count = 0

    def trigger_scenario(self, scenario: str, vehicle_id: str | None = None) -> bool:
        """Apply controlled fault/demo conditions without breaking physics coherence."""
        with self._lock:
            vid = vehicle_id or {
                "overheating": "EV_002",
                "thermal_spike": "EV_002",
                "low_battery": "EV_003",
                "degraded": "EV_004",
                "cell_imbalance": "EV_004",
                "charging": "EV_005",
                "voltage_drop": "EV_004",
                "excessive_current": "EV_002",
                "healthy": "EV_001",
            }.get(scenario, "EV_002")
            v = self._vehicles.get(vid)
            if v is None:
                return False
            if scenario in ("overheating", "thermal_spike"):
                v.scenario = "overheating_critical"
                v.temperature = max(v.temperature, 60.5)
                v.current = -128.0
                v.speed = 92.0
                v.charging_status = False
                v.charging_power = 0.0
            elif scenario == "voltage_drop":
                v.scenario = "voltage_drop"
                v.voltage = max(255.0, v.voltage - 62.0)
                v.current = -145.0
                v.cell_imbalance_v = 0.13
            elif scenario == "excessive_current":
                v.scenario = "excessive_current"
                v.current = -260.0
                v.temperature = max(v.temperature, 53.0)
                v.speed = 112.0
            elif scenario == "cell_imbalance":
                v.has_cell_sensors = True
                v.cell_imbalance_v = 0.14
            elif scenario == "low_battery":
                v.scenario = "low_battery"
                v.soc = 9.2
                v.charging_status = False
                v.charging_power = 0.0
            elif scenario == "charging":
                v.scenario = "charging_vehicle"
                v.charging_status = True
                v.speed = 0.0
                v.soc = min(v.soc, 28.0)
            elif scenario == "degraded":
                v.scenario = "battery_degradation"
                v.soh = 67.5
                v.cell_imbalance_v = 0.115
            elif scenario == "healthy":
                defaults = {d.vehicle_id: d for d in _initial_fleet()}
                self._vehicles[vid] = defaults[vid]
            else:
                return False
            return True

    @staticmethod
    def _next_event_id(vehicle_id: str) -> str:
        return f"evt-{vehicle_id.lower()}-{uuid.uuid4().hex[:12]}"

    @staticmethod
    def _tapered_charge_power_kw(soc: float, temp_c: float, max_kw: float = 45.0) -> float:
        """Model realistic CC-CV charging power tapering above 70% SOC and thermal derating."""
        if soc >= 99.0:
            return 2.0
        if soc <= 65.0:
            base = max_kw
        elif soc <= 82.0:
            base = max_kw * (1.0 - 0.50 * ((soc - 65.0) / 17.0))
        else:
            base = max_kw * max(0.18, 0.50 - 0.32 * ((soc - 82.0) / 18.0))
        thermal_factor = 0.55 if temp_c >= 48.0 else (0.82 if temp_c >= 42.0 else 1.0)
        return round(max(2.0, base * thermal_factor), 2)

    def _compute_cells(self, v: VehicleState) -> list[float] | None:
        if not v.has_cell_sensors:
            return None
        base_cell = max(2.8, min(4.25, v.voltage / 96.0))
        cells = []
        for idx in range(8):
            jitter = self._rng.uniform(-0.004, 0.004)
            offset = (v.cell_imbalance_v * -0.65 if idx == 3 else (v.cell_imbalance_v * 0.35 if idx == 6 else 0.0))
            cells.append(round(max(2.5, min(4.35, base_cell + offset + jitter)), 4))
        return cells

    def _advance_vehicle(self, v: VehicleState, dt_sec: float) -> dict[str, Any]:
        hours = max(0.25, dt_sec) / 3600.0
        usable_kwh = v.rated_capacity_kwh * (v.soh / 100.0)

        if v.scenario == "healthy_commuter":
            v.speed = max(28.0, min(78.0, v.speed + self._rng.uniform(-3.5, 3.5)))
            v.charging_status = False
            v.charging_power = 0.0
            v.current = round(-(v.speed * 0.62 + self._rng.uniform(3.0, 9.0)), 2)
            v.temperature = max(26.0, min(36.0, v.temperature + (30.5 - v.temperature) * 0.15 + self._rng.uniform(-0.25, 0.25)))
            eff_kwh_per_100 = 14.5 + v.speed * 0.04 + self._rng.uniform(-0.25, 0.25)
            v.energy_consumption = round(eff_kwh_per_100, 3)

        elif v.scenario in ("thermal_stress", "overheating_critical"):
            v.speed = max(50.0, min(105.0, v.speed + self._rng.uniform(-4.0, 6.0)))
            v.charging_status = False
            v.charging_power = 0.0
            swing = self._rng.uniform(-22.0, 28.0)
            v.current = round(max(-165.0, min(-42.0, -(v.speed * 0.95 + 12.0) + swing)), 2)
            target_t = 63.0 if v.scenario == "overheating_critical" else 57.5
            v.temperature = max(44.0, min(68.0, v.temperature + (target_t - v.temperature) * 0.14 + self._rng.uniform(-0.2, 0.9)))
            v.energy_consumption = round(19.5 + v.speed * 0.055 + self._rng.uniform(-0.3, 0.3), 3)

        elif v.scenario == "low_battery":
            v.speed = max(18.0, min(55.0, v.speed + self._rng.uniform(-3.0, 2.5)))
            v.charging_status = False
            v.charging_power = 0.0
            v.current = round(-(v.speed * 0.72 + self._rng.uniform(2.0, 7.0)), 2)
            v.temperature = max(28.0, min(39.0, v.temperature + (34.0 - v.temperature) * 0.12 + self._rng.uniform(-0.2, 0.2)))
            v.energy_consumption = round(15.6 + v.speed * 0.04 + self._rng.uniform(-0.2, 0.2), 3)

        elif v.scenario == "battery_degradation":
            v.speed = max(30.0, min(72.0, v.speed + self._rng.uniform(-3.0, 3.0)))
            v.charging_status = False
            v.charging_power = 0.0
            v.current = round(-(v.speed * 0.88 + self._rng.uniform(4.0, 12.0)), 2)
            v.soh = max(65.0, round(v.soh - self._rng.uniform(0.0, 0.005), 3))
            v.temperature = max(35.0, min(46.0, v.temperature + (41.0 - v.temperature) * 0.10 + self._rng.uniform(-0.3, 0.4)))
            v.energy_consumption = round(22.0 + v.speed * 0.06 + self._rng.uniform(-0.3, 0.4), 3)

        elif v.scenario == "excessive_current":
            v.speed = max(70.0, min(125.0, v.speed + self._rng.uniform(-3.0, 5.0)))
            v.charging_status = False
            v.charging_power = 0.0
            v.current = round(-255.0 + self._rng.uniform(-12.0, 12.0), 2)
            v.temperature = max(48.0, min(68.0, v.temperature + 0.6))
            v.energy_consumption = round(25.0 + self._rng.uniform(-0.4, 0.6), 3)

        elif v.scenario == "voltage_drop":
            v.speed = max(25.0, min(60.0, v.speed + self._rng.uniform(-2.0, 2.0)))
            v.charging_status = False
            v.charging_power = 0.0
            v.current = round(-142.0 + self._rng.uniform(-6.0, 6.0), 2)
            v.energy_consumption = round(24.0 + self._rng.uniform(-0.3, 0.3), 3)

        else:  # charging_vehicle
            v.speed = 0.0
            v.charging_status = True
            v.charging_power = self._tapered_charge_power_kw(v.soc, v.temperature, max_kw=45.0)
            v.current = round((v.charging_power * 1000.0) / max(320.0, v.voltage), 2)
            v.temperature = max(31.0, min(43.0, v.temperature + (38.0 - v.temperature) * 0.08 + self._rng.uniform(-0.2, 0.25)))
            v.energy_consumption = round(15.2 + self._rng.uniform(-0.15, 0.15), 3)

        # Correlated SOC integration (accelerated slightly for demo responsiveness while staying coherent)
        power_kw = (v.voltage * v.current) / 1000.0
        delta_soc = (power_kw * hours / max(10.0, usable_kwh)) * 100.0 * (8.0 if v.charging_status else 6.0)
        v.soc = v.soc + delta_soc

        # Keep vehicle profiles representative over continuous sessions
        if v.scenario == "charging_vehicle" and v.soc >= 95.0:
            v.soc = 26.0
        elif v.scenario == "low_battery" and v.soc <= 5.5:
            v.soc = 18.5
        elif v.scenario not in ("low_battery", "charging_vehicle") and v.soc <= 35.0:
            v.soc = 80.0
        v.soc = max(4.0, min(98.5, v.soc))

        # Electro-thermal terminal voltage: OCV(SOC) + I * R_internal - drop_fault + noise
        ocv = 318.0 + (v.soc / 100.0) * 86.0 - (68.0 if v.scenario == "voltage_drop" else 0.0)
        sag = v.current * v.internal_resistance_ohm
        noise = self._rng.uniform(-0.6, 0.6)
        v.voltage = round(max(260.0, min(440.0, ocv + sag + noise)), 2)

        if v.speed > 0.0:
            dist_m = (v.speed * 1000.0 / 3600.0) * max(1.0, dt_sec)
            v.heading_deg = (v.heading_deg + self._rng.uniform(-5.0, 5.0)) % 360.0
            rad = math.radians(v.heading_deg)
            lat_rad = math.radians(v.latitude)
            v.latitude += math.degrees((dist_m * math.cos(rad)) / 6_371_000.0)
            v.longitude += math.degrees((dist_m * math.sin(rad)) / (6_371_000.0 * max(0.1, math.cos(lat_rad))))

        payload: dict[str, Any] = {
            "vehicle_id": v.vehicle_id,
            "event_id": self._next_event_id(v.vehicle_id),
            "timestamp": utc_now_iso(),
            "soc": round(v.soc, 2),
            "soh": round(v.soh, 2),
            "voltage": v.voltage,
            "current": v.current,
            "temperature": round(v.temperature, 2),
            "speed": round(v.speed, 2),
            "latitude": round(v.latitude, 6),
            "longitude": round(v.longitude, 6),
            "charging_status": v.charging_status,
            "charging_power": v.charging_power,
            "energy_consumption": v.energy_consumption,
            "synthetic": True,
            "scenario": v.scenario,
            "battery_capacity_kwh": v.rated_capacity_kwh,
            "cycle_count": v.cycle_count,
        }
        cells = self._compute_cells(v)
        if cells is not None:
            payload["cell_voltages"] = cells
        return payload

    def step_batch(self, dt_sec: float = 2.0, force: bool = False) -> list[dict[str, Any]]:
        """Emit one event per active unpaused vehicle unless fleet is paused/stopped."""
        with self._lock:
            if not force and (not self._running or self._paused):
                return []
            self._tick_count += 1
            return [
                self._advance_vehicle(self._vehicles[vid], dt_sec)
                for vid in sorted(self._vehicles.keys())
                if force or not self._vehicles[vid].paused
            ]

    def build_invalid_sample(self, case: str = "soc_out_of_range", vehicle_id: str = "EV_001") -> tuple[str, bytes]:
        """Generate a deliberate invalid test payload while preserving key metadata."""
        with self._lock:
            ref = self._vehicles.get(vehicle_id) or next(iter(self._vehicles.values()))
            base = copy.deepcopy(self._advance_vehicle(ref, 1.0))
        base["vehicle_id"] = vehicle_id
        if case == "missing_soc":
            base.pop("soc", None)
        elif case == "missing_event_id":
            base.pop("event_id", None)
        elif case == "bad_type_charging_status":
            base["charging_status"] = "yes"
        elif case == "soc_out_of_range":
            base["soc"] = 142.5
        elif case == "soh_out_of_range":
            base["soh"] = -5.0
        elif case == "bad_temperature":
            base["temperature"] = 999.9
        elif case == "bad_timestamp":
            base["timestamp"] = "not-a-timestamp"
        elif case == "malformed_json":
            return vehicle_id, b'{"vehicle_id": "EV_001", "soc": '
        else:
            base["soc"] = 142.5
        return vehicle_id, json.dumps(base).encode("utf-8")

# --- streaming.py ---
"""Condense Kafka streaming client with failure handling and exponential reconnection."""


import logging
import threading
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Protocol


log_streaming = logging.getLogger("evision.streaming")


@dataclass(frozen=True)
class ReceivedRecord:
    """Transport-agnostic message envelope from Kafka or memory queue."""

    topic: str
    partition: int
    offset: int
    key: str | None
    value: bytes
    raw_handle: Any = None


class EventTransport(Protocol):
    """Contract shared between live Condense Kafka transport and test doubles."""

    @property
    def connection_status(self) -> str: ...
    @property
    def last_error(self) -> str | None: ...
    @property
    def reconnect_count(self) -> int: ...
    def produce_bytes(self, topic: str, key: str | None, payload: bytes, best_effort: bool = False) -> bool: ...
    def subscribe(self, topics: list[str], group_id: str) -> None: ...
    def poll_record(self, timeout_sec: float = 0.5) -> ReceivedRecord | None: ...
    def commit(self, record: ReceivedRecord) -> None: ...
    def close(self) -> None: ...


class InMemoryTransport:
    """Thread-safe in-memory topic transport for hermetic unit and pipeline tests."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._topics: dict[str, deque[ReceivedRecord]] = defaultdict(deque)
        self._subscribed: list[str] = []
        self._offsets: dict[str, int] = defaultdict(int)
        self.committed: list[tuple[str, int, int]] = []
        self._connection_status = "connected"
        self._last_error: str | None = None
        self._reconnect_count = 0

    @property
    def connection_status(self) -> str:
        return self._connection_status

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @property
    def reconnect_count(self) -> int:
        return self._reconnect_count

    def produce_bytes(self, topic: str, key: str | None, payload: bytes, best_effort: bool = False) -> bool:
        with self._lock:
            off = self._offsets[topic]
            self._offsets[topic] = off + 1
            self._topics[topic].append(
                ReceivedRecord(topic=topic, partition=0, offset=off, key=key, value=payload)
            )
        return True

    def subscribe(self, topics: list[str], group_id: str) -> None:
        with self._lock:
            self._subscribed = list(topics)
            self._connection_status = "connected"

    def poll_record(self, timeout_sec: float = 0.5) -> ReceivedRecord | None:
        with self._lock:
            for t in self._subscribed:
                if self._topics[t]:
                    return self._topics[t].popleft()
        return None

    def drain_topic(self, topic: str) -> list[ReceivedRecord]:
        with self._lock:
            items = list(self._topics[topic])
            self._topics[topic].clear()
            return items

    def commit(self, record: ReceivedRecord) -> None:
        with self._lock:
            self.committed.append((record.topic, record.partition, record.offset))

    def close(self) -> None:
        self._connection_status = "disconnected"


class KafkaTransport:
    """Confluent-Kafka SASL/SCRAM client with reconnect backoff and manual commit."""

    def __init__(self, config: AppConfig, client_factory: Any = None) -> None:
        self._config = config
        self._lock = threading.Lock()
        self._connection_status = "initializing"
        self._last_error: str | None = None
        self._reconnect_count = 0
        self._topics: list[str] = []
        self._group_id: str | None = None
        self._consecutive_poll_errors = 0
        self._non_retriable_topics: set[str] = set()

        if client_factory is None:
            from confluent_kafka import Consumer, Producer  # type: ignore

            self._make_producer = lambda cfg: Producer(cfg)
            self._make_consumer = lambda cfg: Consumer(cfg)
        else:
            self._make_producer = client_factory.make_producer
            self._make_consumer = client_factory.make_consumer

        self._producer: Any = self._make_producer(config.base_kafka_config())
        self._consumer: Any = None
        self._connection_status = "connected"

    @property
    def connection_status(self) -> str:
        with self._lock:
            return self._connection_status

    @property
    def last_error(self) -> str | None:
        with self._lock:
            return self._last_error

    @property
    def reconnect_count(self) -> int:
        with self._lock:
            return self._reconnect_count

    def _backoff_delay(self, attempt: int) -> float:
        return min(
            self._config.reconnect_max_delay_sec,
            self._config.reconnect_base_delay_sec * (2 ** max(0, attempt - 1)),
        )

    def _reconnect_producer(self, attempt: int) -> None:
        with self._lock:
            self._connection_status = "reconnecting"
            self._reconnect_count += 1
        delay = self._backoff_delay(attempt)
        log_streaming.warning("Reconnecting Kafka producer in %.2fs (attempt=%d)", delay, attempt)
        time.sleep(delay)
        self._producer = self._make_producer(self._config.base_kafka_config())

    def _reconnect_consumer(self, attempt: int) -> None:
        with self._lock:
            self._connection_status = "reconnecting"
            self._reconnect_count += 1
        delay = self._backoff_delay(attempt)
        log_streaming.warning("Reconnecting Kafka consumer in %.2fs (attempt=%d)", delay, attempt)
        time.sleep(delay)
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:
                pass
            self._consumer = None
        if self._group_id and self._topics:
            self._open_consumer(self._topics, self._group_id)

    def _open_consumer(self, topics: list[str], group_id: str) -> None:
        cfg = {
            **self._config.base_kafka_config(),
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": self._config.kafka_auto_offset_reset,
        }
        consumer = self._make_consumer(cfg)
        consumer.subscribe(topics)
        self._consumer = consumer
        with self._lock:
            self._connection_status = "connected"

    def produce_bytes(self, topic: str, key: str | None, payload: bytes, best_effort: bool = False) -> bool:
        if best_effort and topic in self._non_retriable_topics:
            return False
        encoded_key = key.encode("utf-8") if key is not None else None
        for attempt in (1, 2):
            delivery: dict[str, Any] = {"done": False, "err": None}

            def _on_delivery(err: Any, _msg: Any) -> None:
                delivery["done"] = True
                delivery["err"] = str(err) if err is not None else None

            try:
                self._producer.produce(topic=topic, key=encoded_key, value=payload, on_delivery=_on_delivery)
                remaining = self._producer.flush(timeout=10.0)
                if remaining == 0 and delivery["err"] is None:
                    with self._lock:
                        self._connection_status = "connected"
                        self._last_error = None
                    return True
                err_msg = delivery["err"] or f"Flush timed out ({remaining} pending)"
            except Exception as exc:
                err_msg = str(exc)

            is_topic_policy_err = (
                "UNKNOWN_TOPIC_OR_PART" in err_msg or "TOPIC_AUTHORIZATION_FAILED" in err_msg
            )
            if best_effort and is_topic_policy_err:
                self._non_retriable_topics.add(topic)
                log_streaming.warning("Disabling optional downstream topic %s (non-retriable broker response: %s)", topic, err_msg)
                return False

            with self._lock:
                self._last_error = err_msg
                self._connection_status = "reconnecting" if attempt == 1 else "disconnected"
            log_streaming.error("Kafka produce failed (topic=%s, attempt=%d): %s", topic, attempt, err_msg)
            if attempt == 1:
                try:
                    self._reconnect_producer(attempt)
                except Exception as exc:
                    with self._lock:
                        self._last_error = str(exc)
                        self._connection_status = "disconnected"
                    return False
        return False

    def subscribe(self, topics: list[str], group_id: str) -> None:
        self._topics = list(topics)
        self._group_id = group_id
        if self._consumer is not None:
            self._consumer.close()
        self._open_consumer(self._topics, group_id)

    def poll_record(self, timeout_sec: float = 0.5) -> ReceivedRecord | None:
        if self._consumer is None:
            return None
        try:
            msg = self._consumer.poll(timeout=timeout_sec)
        except Exception as exc:
            with self._lock:
                self._last_error = str(exc)
            log_streaming.error("Kafka consumer poll exception: %s", exc)
            self._reconnect_consumer(1)
            return None

        if msg is None:
            return None
        if msg.error():
            err_str = str(msg.error())
            if "PARTITION_EOF" not in err_str:
                should_reconnect = False
                with self._lock:
                    self._last_error = err_str
                    if "UNKNOWN_TOPIC_OR_PART" in err_str or "TRANSPORT" in err_str or "TIMED_OUT" in err_str or "BROKER" in err_str:
                        self._connection_status = "reconnecting"
                        self._consecutive_poll_errors += 1
                        if self._consecutive_poll_errors >= 3:
                            self._consecutive_poll_errors = 0
                            should_reconnect = True
                log_streaming.warning("Kafka consumer notice: %s", err_str)
                if should_reconnect:
                    self._reconnect_consumer(1)
            return None

        with self._lock:
            self._connection_status = "connected"
            self._last_error = None
            self._consecutive_poll_errors = 0
        raw_key = msg.key()
        key_str = raw_key.decode("utf-8", errors="replace") if raw_key is not None else None
        val = msg.value()
        return ReceivedRecord(
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
            key=key_str,
            value=val if isinstance(val, (bytes, bytearray)) else b"",
            raw_handle=msg,
        )

    def commit(self, record: ReceivedRecord) -> None:
        if self._consumer is not None and record.raw_handle is not None:
            try:
                self._consumer.commit(message=record.raw_handle, asynchronous=False)
            except Exception as exc:
                with self._lock:
                    self._last_error = str(exc)
                log_streaming.warning("Kafka commit failed: %s", exc)

    def close(self) -> None:
        try:
            if self._producer is not None:
                self._producer.flush(timeout=5.0)
        finally:
            if self._consumer is not None:
                self._consumer.close()
                self._consumer = None
            with self._lock:
                self._connection_status = "disconnected"

# --- validation.py ---
"""Strict EV telemetry validation, optional cell checks, and duplicate protection."""


import json
import math
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any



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

# --- normalization.py ---
"""Data normalization producing canonical processed EV telemetry envelopes."""


from typing import Any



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

# --- monitoring.py ---
"""Live monitoring state, connection health tracking, and structured logging."""


import logging
import threading
from collections import deque
from typing import Any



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

# --- intelligence.py ---
"""Unified EV Telemetry, Battery Health, Smart Charging, and Maintenance Engine."""


import math
import statistics
import threading
import uuid
from bisect import insort
from collections import Counter, deque
from datetime import datetime, timezone
from typing import Any


SOH_CONDITION_NOTE = (
    "Simulated capacity & health model combining BMS SOH telemetry, coulomb/cycle exposure, "
    "and thermal stress; distinct from immediate safety alerts and not derived from voltage+temperature alone."
)

RISK_FORMULA_NOTE = (
    "Heuristic Risk Index (0-100) = Thermal (0-30) + Voltage/Cell Deviation (0-20) + "
    "SOH Loss (0-25) + Current Anomaly (0-15) + Recent Fault Frequency (0-10). Not a failure probability."
)


def _iso_to_epoch(ts: str) -> float:
    norm = f"{ts[:-1]}+00:00" if ts.endswith(("Z", "z")) else ts
    dt = datetime.fromisoformat(norm)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _slope_per_min(points: list[tuple[float, float]]) -> float | None:
    """Ordinary least squares slope in units/minute; returns None if span < 4s."""
    if len(points) < 2:
        return None
    t0 = points[0][0]
    span = points[-1][0] - t0
    if span < 4.0:
        return None
    xs = [(t - t0) / 60.0 for t, _ in points]
    ys = [v for _, v in points]
    mx = sum(xs) / len(xs)
    my = sum(ys) / len(ys)
    denom = sum((x - mx) ** 2 for x in xs)
    if denom <= 1e-9:
        return 0.0
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    return round(num / denom, 3)


def estimate_charging_duration_and_cost(
    current_soc: float,
    target_soc: float,
    usable_capacity_kwh: float,
    max_charger_kw: float,
    temp_c: float,
    tariffs: dict[str, Any],
    efficiency: float = 0.91,
) -> dict[str, Any]:
    """Simulate non-linear CC-CV tapered charging duration and multi-tariff costs."""
    target = max(current_soc, min(100.0, target_soc))
    if target <= current_soc or max_charger_kw <= 0.1:
        return {
            "target_soc": round(target, 1),
            "energy_to_deliver_kwh": 0.0,
            "grid_energy_kwh": 0.0,
            "estimated_duration_min": 0.0,
            "taper_stages": [],
            "costs_by_window": {"off_peak": 0.0, "standard": 0.0, "peak": 0.0},
            "potential_savings": 0.0,
            "currency": tariffs.get("currency", "USD"),
        }

    thermal_derate = 0.55 if temp_c >= 48.0 else (0.82 if temp_c >= 42.0 else 1.0)
    total_hours = 0.0
    step_soc = 1.0
    soc_cursor = current_soc
    while soc_cursor < target - 1e-6:
        chunk = min(step_soc, target - soc_cursor)
        mid = soc_cursor + chunk * 0.5
        if mid < 65.0:
            taper = 1.0
        elif mid < 82.0:
            taper = 1.0 - 0.50 * ((mid - 65.0) / 17.0)
        else:
            taper = max(0.18, 0.50 - 0.32 * ((mid - 82.0) / 18.0))
        eff_power = max(2.0, max_charger_kw * taper * thermal_derate)
        kwh_slice = usable_capacity_kwh * (chunk / 100.0)
        total_hours += (kwh_slice / max(0.5, efficiency)) / eff_power
        soc_cursor += chunk

    energy_delivered = usable_capacity_kwh * ((target - current_soc) / 100.0)
    grid_energy = energy_delivered / max(0.5, efficiency)

    off_peak = round(grid_energy * float(tariffs["off_peak_rate"]), 2)
    standard = round(grid_energy * float(tariffs["standard_rate"]), 2)
    peak = round(grid_energy * float(tariffs["peak_rate"]), 2)
    return {
        "target_soc": round(target, 1),
        "energy_to_deliver_kwh": round(energy_delivered, 2),
        "grid_energy_kwh": round(grid_energy, 2),
        "estimated_duration_min": round(total_hours * 60.0, 1),
        "effective_avg_power_kw": round(grid_energy / max(1e-4, total_hours), 2),
        "thermal_derating_factor": thermal_derate,
        "taper_stages": [
            {"band": "0-65% (CC)", "power_factor": 1.0},
            {"band": "65-82% (Taper)", "power_factor": 0.75},
            {"band": "82-100% (CV)", "power_factor": 0.30},
        ],
        "costs_by_window": {"off_peak": off_peak, "standard": standard, "peak": peak},
        "potential_savings": round(max(0.0, peak - off_peak), 2),
        "currency": tariffs.get("currency", "USD"),
    }


def classify_soh_condition(soh: float) -> str:
    """Classify battery longevity condition distinctly from immediate safety status."""
    if soh >= 92.0:
        return "Excellent"
    if soh >= 85.0:
        return "Good"
    if soh >= 78.0:
        return "Fair"
    if soh >= 70.0:
        return "Degraded"
    return "Critical"


class IntelligenceEngine:
    """Stateful real-time Phase 2-5 analytics engine fed strictly by processed telemetry."""

    def __init__(self, cfg: AppConfig, max_history_per_vehicle: int = 360) -> None:
        self.cfg = cfg
        self._lock = threading.Lock()
        self._max_history = max(30, max_history_per_vehicle)

        # Configurable runtime preferences (editable via UI/API)
        self.user_controls: dict[str, Any] = {
            "target_soc": 85.0,
            "max_budget": 15.0,
            "departure_hour": 7,
            "rated_capacity_kwh": 50.0,
            "soh_threshold_pct": cfg.soh_rul_threshold_pct,
            "temp_warning_c": cfg.temp_warning_c,
            "temp_critical_c": cfg.temp_critical_c,
            "tariff": {
                "currency": cfg.tariff_currency,
                "off_peak_rate": cfg.tariff_off_peak_rate,
                "standard_rate": cfg.tariff_standard_rate,
                "peak_rate": cfg.tariff_peak_rate,
                "synthetic_notice": "Configurable synthetic utility tariff schedule (not live grid feed).",
            },
        }

        self._history: dict[str, deque[tuple[float, dict[str, Any]]]] = {}
        self._latest_state: dict[str, dict[str, Any]] = {}
        self._sessions: dict[str, dict[str, Any]] = {}
        self._completed_sessions: deque[dict[str, Any]] = deque(maxlen=50)
        self._active_alerts: dict[str, dict[str, Any]] = {}
        self._alert_history: deque[dict[str, Any]] = deque(maxlen=200)
        self._alert_cooldown: dict[tuple[str, str, str], float] = {}
        self._fault_counts: dict[str, int] = {}
        self._fault_distribution: Counter[str] = Counter()
        self._maintenance_history: deque[dict[str, Any]] = deque(maxlen=100)
        self._recent_anomalies: deque[dict[str, Any]] = deque(maxlen=100)
        self._runtime_inject_invalid_every_n = cfg.inject_invalid_every_n

    def reset_state(self, vehicle_id: str | None = None) -> None:
        """Clear runtime analytics for one vehicle or entire fleet during reset/demo."""
        with self._lock:
            if vehicle_id is None:
                self._history.clear()
                self._latest_state.clear()
                self._sessions.clear()
                self._completed_sessions.clear()
                self._active_alerts.clear()
                self._alert_history.clear()
                self._alert_cooldown.clear()
                self._fault_counts.clear()
                self._fault_distribution.clear()
                self._maintenance_history.clear()
                self._recent_anomalies.clear()
            else:
                self._history.pop(vehicle_id, None)
                self._latest_state.pop(vehicle_id, None)
                self._sessions.pop(vehicle_id, None)
                self._fault_counts.pop(vehicle_id, None)
                for aid in [k for k, v in self._active_alerts.items() if v["vehicle_id"] == vehicle_id]:
                    self._active_alerts.pop(aid, None)

    def update_controls(self, updates: dict[str, Any]) -> dict[str, Any]:
        """Validate and apply user-configured thresholds, targets, and tariffs."""
        with self._lock:
            if "target_soc" in updates:
                self.user_controls["target_soc"] = max(20.0, min(100.0, float(updates["target_soc"])))
            if "max_budget" in updates:
                self.user_controls["max_budget"] = max(1.0, min(500.0, float(updates["max_budget"])))
            if "departure_hour" in updates:
                self.user_controls["departure_hour"] = max(0, min(23, int(updates["departure_hour"])))
            if "rated_capacity_kwh" in updates:
                self.user_controls["rated_capacity_kwh"] = max(10.0, min(300.0, float(updates["rated_capacity_kwh"])))
            if "soh_threshold_pct" in updates:
                self.user_controls["soh_threshold_pct"] = max(50.0, min(95.0, float(updates["soh_threshold_pct"])))
            if "temp_warning_c" in updates:
                self.user_controls["temp_warning_c"] = max(35.0, min(80.0, float(updates["temp_warning_c"])))
            if "temp_critical_c" in updates:
                self.user_controls["temp_critical_c"] = max(45.0, min(95.0, float(updates["temp_critical_c"])))
            if self.user_controls["temp_critical_c"] <= self.user_controls["temp_warning_c"]:
                self.user_controls["temp_critical_c"] = min(95.0, self.user_controls["temp_warning_c"] + 2.0)
            if isinstance(updates.get("tariff"), dict):
                t = updates["tariff"]
                for k in ("off_peak_rate", "standard_rate", "peak_rate"):
                    if k in t:
                        self.user_controls["tariff"][k] = max(0.01, min(10.0, float(t[k])))
                if t.get("currency"):
                    self.user_controls["tariff"]["currency"] = str(t["currency"])[:8]
            return {**self.user_controls, "tariff": dict(self.user_controls["tariff"])}

    def acknowledge_alert(self, alert_id: str) -> bool:
        with self._lock:
            alert = self._active_alerts.get(alert_id)
            if not alert:
                return False
            alert["acknowledged"] = True
            alert["acknowledged_at"] = utc_now_iso()
            return True

    def resolve_alert(self, alert_id: str) -> bool:
        with self._lock:
            alert = self._active_alerts.pop(alert_id, None)
            if not alert:
                return False
            alert["status"] = "resolved"
            alert["resolved_at"] = utc_now_iso()
            self._alert_history.appendleft(alert)
            self._maintenance_history.appendleft(
                {
                    "timestamp": alert["resolved_at"],
                    "vehicle_id": alert["vehicle_id"],
                    "category": alert["category"],
                    "action": f"Alert resolved: {alert['title']}",
                    "severity": alert["severity"],
                }
            )
            return True

    def _insert_ordered_sample(
        self, vid: str, epoch: float, source_event: dict[str, Any]
    ) -> tuple[str, list[dict[str, Any]]]:
        """Insert event chronologically and assess ordering / missing gap status."""
        buf = self._history.setdefault(vid, deque(maxlen=self._max_history))
        prev_epoch = buf[-1][0] if buf else None
        quality = "good"
        if prev_epoch is not None:
            if epoch < prev_epoch:
                quality = "out_of_order_corrected"
            elif (epoch - prev_epoch) > max(15.0, (self.cfg.sim_interval_ms / 1000.0) * 5.0):
                quality = "gap_detected"

        if not buf or epoch >= buf[-1][0]:
            buf.append((epoch, source_event))
        else:
            ordered = list(buf)
            idx = 0
            while idx < len(ordered) and ordered[idx][0] <= epoch:
                idx += 1
            ordered.insert(idx, (epoch, source_event))
            buf.clear()
            for item in ordered[-self._max_history:]:
                buf.append(item)

        if len(buf) < 2 and quality == "good":
            quality = "warming_up"
        return quality, [item[1] for item in buf]

    def _update_charging_session(
        self, vid: str, epoch: float, source: dict[str, Any], usable_kwh: float
    ) -> dict[str, Any]:
        ts = source["timestamp"]
        soc = float(source["soc"])
        charging = bool(source["charging_status"])
        power_kw = float(source["charging_power"])
        temp_c = float(source["temperature"])
        target_soc = float(self.user_controls["target_soc"])
        sess = self._sessions.get(vid)

        if charging:
            if sess is None or sess["status"] != "active":
                sess = {
                    "session_id": f"chg-{vid.lower()}-{uuid.uuid4().hex[:8]}",
                    "vehicle_id": vid,
                    "start_time": ts,
                    "start_epoch": epoch,
                    "last_epoch": epoch,
                    "end_time": None,
                    "starting_soc": soc,
                    "current_soc": soc,
                    "target_soc": target_soc,
                    "charging_power_kw": power_kw,
                    "energy_delivered_kwh": 0.0,
                    "duration_sec": 0.0,
                    "status": "paused_safety" if temp_c >= self.user_controls["temp_critical_c"] else "active",
                }
                self._sessions[vid] = sess
            else:
                dt_h = max(0.0, min(60.0, epoch - float(sess["last_epoch"]))) / 3600.0
                sess["energy_delivered_kwh"] = round(
                    float(sess["energy_delivered_kwh"]) + max(0.0, power_kw) * dt_h, 4
                )
                sess["duration_sec"] = round(max(0.0, epoch - float(sess["start_epoch"])), 1)
                sess["last_epoch"] = epoch
                sess["current_soc"] = soc
                sess["target_soc"] = target_soc
                sess["charging_power_kw"] = power_kw
                sess["status"] = "paused_safety" if temp_c >= self.user_controls["temp_critical_c"] else "active"
            return dict(sess)

        if sess is not None and sess["status"] in ("active", "paused_safety"):
            sess["status"] = "completed"
            sess["end_time"] = ts
            sess["current_soc"] = soc
            self._completed_sessions.appendleft(dict(sess))
            self._sessions.pop(vid, None)
            return dict(sess)

        return {
            "session_id": None,
            "vehicle_id": vid,
            "start_time": None,
            "end_time": None,
            "starting_soc": soc,
            "current_soc": soc,
            "target_soc": target_soc,
            "charging_power_kw": 0.0,
            "energy_delivered_kwh": 0.0,
            "duration_sec": 0.0,
            "status": "idle",
        }

    def _build_charging_recommendation(
        self, vid: str, source: dict[str, Any], soh_pct: float, usable_kwh: float, faults: list[dict[str, Any]]
    ) -> dict[str, Any]:
        temp_c = float(source["temperature"])
        soc = float(source["soc"])
        soh = soh_pct
        target_soc = float(self.user_controls["target_soc"])
        max_budget = float(self.user_controls["max_budget"])
        dep_hr = int(self.user_controls["departure_hour"])
        tariffs = self.user_controls["tariff"]

        has_critical_safety = temp_c >= self.user_controls["temp_critical_c"] or any(
            f["severity"] == "CRITICAL" and f["category"] in ("thermal_anomaly", "voltage_anomaly", "charging_fault")
            for f in faults
        )
        effective_power = 22.0 if soh < 78.0 else (28.0 if temp_c >= self.user_controls["temp_warning_c"] else 45.0)
        plan = estimate_charging_duration_and_cost(
            current_soc=soc,
            target_soc=target_soc,
            usable_capacity_kwh=usable_kwh,
            max_charger_kw=effective_power,
            temp_c=temp_c,
            tariffs=tariffs,
        )

        reasons: list[str] = []
        if has_critical_safety:
            action = "HOLD_CHARGING_UNSAFE"
            opt_window = "Blocked pending thermal/safety inspection"
            rec_power = 0.0
            reasons.append(f"Battery temp ({temp_c} C) or critical fault violates safe charging envelope.")
            priority = "CRITICAL"
        elif soc < 20.0:
            action = "CHARGE_IMMEDIATELY"
            opt_window = "Immediate start -> shift remainder to 00:00-06:00 off-peak"
            rec_power = effective_power
            reasons.append(f"Low SOC ({soc}%) requires prompt replenishment.")
            if temp_c >= self.user_controls["temp_warning_c"]:
                reasons.append(f"Thermal derating applied ({rec_power} kW cap at {temp_c} C).")
            priority = "HIGH"
        elif soc < target_soc:
            action = "SCHEDULE_OFF_PEAK"
            opt_window = f"00:00-06:00 UTC (ready before {dep_hr:02d}:00 departure)"
            rec_power = effective_power
            reasons.append(
                f"Off-peak tariff saves {plan['currency']} {plan['potential_savings']} vs peak schedule."
            )
            if soh < 78.0:
                reasons.append(f"Reduced {rec_power} kW rate recommended for degraded pack (SOH {soh}%).")
            priority = "MEDIUM"
        else:
            action = "NO_CHARGE_NEEDED"
            opt_window = "Already at/above configured target SOC"
            rec_power = 0.0
            reasons.append(f"SOC ({soc}%) meets configured target ({target_soc}%).")
            priority = "LOW"

        est_cost = plan["costs_by_window"]["off_peak"]
        est_std = plan["costs_by_window"]["standard"]
        within_budget = est_cost <= max_budget
        if not within_budget:
            reasons.append(f"Estimated off-peak cost ({plan['currency']} {est_cost}) exceeds budget ({max_budget}).")

        return {
            "vehicle_id": vid,
            "action": action,
            "priority": priority,
            "safe_to_charge": not has_critical_safety,
            "optimal_window": opt_window,
            "departure_hour": dep_hr,
            "recommended_target_soc": target_soc,
            "recommended_power_kw": rec_power,
            "estimated_duration_min": plan["estimated_duration_min"],
            "estimated_cost_off_peak": est_cost,
            "estimated_cost_standard": est_std,
            "estimated_cost_peak": plan["costs_by_window"]["peak"],
            "potential_savings": plan["potential_savings"],
            "within_budget": within_budget,
            "currency": plan["currency"],
            "monthly_estimate": round(est_cost * 12.0, 2),
            "explanations": reasons,
        }

    def _detect_faults_and_risk(
        self,
        vid: str,
        source: dict[str, Any],
        derived: dict[str, Any],
        cell_info: dict[str, Any],
        quality: str,
        hist_slice: list[dict[str, Any]],
        epoch: float,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        temp_c = float(source["temperature"])
        volt = float(source["voltage"])
        curr = float(source["current"])
        soc = float(source["soc"])
        soh = float(source["soh"])
        energy = float(source["energy_consumption"])
        charging = bool(source["charging_status"])
        pwr = float(source["charging_power"])
        ts = source["timestamp"]

        temp_warn = float(self.user_controls["temp_warning_c"])
        temp_crit = float(self.user_controls["temp_critical_c"])
        faults: list[dict[str, Any]] = []

        def _add(category: str, severity: str, reason: str, action: str, obs: dict[str, Any], conf: float) -> None:
            faults.append(
                {
                    "fault_id": f"flt-{vid.lower()}-{uuid.uuid4().hex[:6]}",
                    "vehicle_id": vid,
                    "timestamp": ts,
                    "category": category,
                    "severity": severity,
                    "observed_measurements": obs,
                    "detection_reason": reason,
                    "recommended_action": action,
                    "confidence": round(conf, 2),
                }
            )

        # 1. Thermal anomaly
        if temp_c >= temp_crit:
            _add(
                "thermal_anomaly",
                "CRITICAL",
                f"Battery temperature {temp_c} C exceeded critical limit ({temp_crit} C).",
                "Reduce load immediately, activate thermal cooling, block fast charging.",
                {"temperature_c": temp_c, "threshold_c": temp_crit},
                0.96,
            )
        elif temp_c >= temp_warn:
            _add(
                "thermal_anomaly",
                "WARNING",
                f"Battery temperature {temp_c} C exceeded warning threshold ({temp_warn} C).",
                "Derate power draw and monitor thermal trend.",
                {"temperature_c": temp_c, "threshold_c": temp_warn},
                0.90,
            )

        # 2. Voltage anomaly & statistical deviation
        v_var = float(derived.get("voltage_variation_v") or 0.0)
        if volt < 305.0 or volt > 432.0:
            _add(
                "voltage_anomaly",
                "CRITICAL",
                f"Pack voltage {volt} V outside safe operating window [305, 432] V.",
                "Inspect BMS contactor & pack strings immediately.",
                {"voltage_v": volt, "variation_v": v_var},
                0.94,
            )
        elif v_var > 28.0:
            _add(
                "voltage_anomaly",
                "WARNING",
                f"High short-window voltage swing ({v_var} V).",
                "Check high-resistance busbar connections under load.",
                {"voltage_v": volt, "variation_v": v_var},
                0.82,
            )

        # 3. Current anomaly
        if abs(curr) >= 200.0:
            _add(
                "current_anomaly",
                "CRITICAL",
                f"Over-current spike detected ({curr} A).",
                "Trigger current limiter and inspect inverter/charger stage.",
                {"current_a": curr},
                0.95,
            )
        elif abs(curr) >= 130.0:
            _add(
                "current_anomaly",
                "WARNING",
                f"Sustained high current stress ({curr} A).",
                "Avoid aggressive acceleration or derate charger demand.",
                {"current_a": curr},
                0.85,
            )

        # 4. Battery degradation (honors user-configurable SOH RUL threshold)
        soh_thresh_pct = float(self.user_controls["soh_threshold_pct"])
        if soh < soh_thresh_pct:
            _add(
                "battery_degradation",
                "CRITICAL",
                f"SOH ({soh}%) fell below configured service threshold ({soh_thresh_pct}%).",
                "Schedule battery pack replacement or second-life repurposing evaluation.",
                {"soh_pct": soh, "threshold_soh_pct": soh_thresh_pct, "energy_consumption_kwh_100km": energy},
                0.88,
            )
        elif soh < (soh_thresh_pct + 8.0) or energy > 22.0:
            _add(
                "battery_degradation",
                "WARNING",
                f"Elevated pack degradation/efficiency loss (SOH={soh}%, consumption={energy} kWh/100km).",
                "Schedule SOH capacity diagnostic calibration cycle.",
                {"soh_pct": soh, "threshold_soh_pct": soh_thresh_pct, "energy_consumption_kwh_100km": energy},
                0.80,
            )

        # 5. Charging fault
        if charging and pwr < 1.0 and soc < 95.0:
            _add(
                "charging_fault",
                "WARNING",
                f"Active charging session stalled (charging_power={pwr} kW at SOC={soc}%).",
                "Verify EVSE handshake and connector pilot signal.",
                {"charging_status": charging, "charging_power_kw": pwr, "soc_pct": soc},
                0.86,
            )

        # 6. Cell imbalance (strictly only if cell_voltages present)
        if cell_info.get("available"):
            spread_v = float(cell_info["spread_mv"]) / 1000.0
            if spread_v >= self.cfg.cell_imbalance_crit_v:
                _add(
                    "cell_imbalance",
                    "CRITICAL",
                    f"Severe cell voltage imbalance ({cell_info['spread_mv']} mV across cells).",
                    "Perform module balancing service and isolate weak cell group.",
                    {"spread_mv": cell_info["spread_mv"], "abnormal_cells": cell_info["abnormal_cell_indices"]},
                    0.92,
                )
            elif spread_v >= self.cfg.cell_imbalance_warn_v:
                _add(
                    "cell_imbalance",
                    "WARNING",
                    f"Cell voltage spread {cell_info['spread_mv']} mV exceeds {int(self.cfg.cell_imbalance_warn_v * 1000)} mV.",
                    "Enable top-balancing hold at end of next slow AC charge.",
                    {"spread_mv": cell_info["spread_mv"], "abnormal_cells": cell_info["abnormal_cell_indices"]},
                    0.83,
                )

        # 7. Sensor / data-quality fault & low SOC alert + statistical z-score detector
        if quality in ("gap_detected", "out_of_order_corrected"):
            _add(
                "sensor_data_quality_fault",
                "INFO" if quality == "out_of_order_corrected" else "WARNING",
                f"Stream telemetry quality anomaly: {quality}.",
                "Inspect telematics link stability & gateway NTP sync.",
                {"data_quality_status": quality},
                0.78,
            )

        if len(hist_slice) >= 10:
            baseline = hist_slice[-15:-1]
            temps = [float(item["temperature"]) for item in baseline]
            if len(temps) >= 5:
                sd = statistics.pstdev(temps)
                mu = statistics.mean(temps)
                if sd > 0.25 and abs(temp_c - mu) / sd >= 3.2 and not any(f["category"] == "thermal_anomaly" for f in faults):
                    _add(
                        "thermal_anomaly",
                        "WARNING",
                        f"Statistical thermal z-score anomaly ({temp_c} C vs rolling mean {mu:.1f} C).",
                        "Verify coolant pump flow and thermistor reading.",
                        {"temperature_c": temp_c, "rolling_mean_c": round(mu, 2)},
                        0.76,
                    )

        # Track fault distribution & alert lifecycle with suppression
        for f in faults:
            self._fault_distribution[f["category"]] += 1
            self._fault_counts[vid] = self._fault_counts.get(vid, 0) + 1
            self._recent_anomalies.appendleft(f)
            self._upsert_alert(vid, f, epoch)

        # Low battery info/warning notice separate from safety faults
        if soc <= 12.0 and not charging:
            self._upsert_alert(
                vid,
                {
                    "category": "charging_requirement",
                    "severity": "WARNING",
                    "detection_reason": f"Low SOC {soc}% with ~{derived['estimated_remaining_range_km']} km range remaining.",
                    "recommended_action": "Route vehicle to nearest available charger.",
                    "observed_measurements": {"soc": soc, "range_km": derived["estimated_remaining_range_km"]},
                },
                epoch,
                title=f"{vid} Low Battery Warning ({soc}%)",
            )

        # Documented heuristic risk score (0-100)
        thermal_pts = min(30.0, max(0.0, (temp_c - 32.0) * 1.05))
        cell_mv = float(cell_info.get("spread_mv") or 0.0)
        voltage_pts = min(20.0, (v_var * 0.45) + (cell_mv / 8.0) + (12.0 if volt < 310.0 else 0.0))
        soh_pts = min(25.0, max(0.0, (100.0 - soh) * 0.8))
        curr_pts = min(15.0, max(0.0, (abs(curr) - 70.0) * 0.12))
        freq_pts = min(10.0, self._fault_counts.get(vid, 0) * 1.2)
        total_risk = round(min(100.0, thermal_pts + voltage_pts + soh_pts + curr_pts + freq_pts), 1)

        risk_breakdown = {
            "total_risk_score": total_risk,
            "components": {
                "thermal": round(thermal_pts, 1),
                "voltage_and_cells": round(voltage_pts, 1),
                "soh_loss": round(soh_pts, 1),
                "current": round(curr_pts, 1),
                "recurring_faults": round(freq_pts, 1),
            },
            "formula_note": RISK_FORMULA_NOTE,
        }
        return faults, risk_breakdown

    def _upsert_alert(
        self, vid: str, fault: dict[str, Any], epoch: float, title: str | None = None
    ) -> dict[str, Any]:
        cat = fault["category"]
        sev = fault["severity"]
        key = (vid, cat, sev)

        # Update existing open alert matching (vehicle_id, category, severity) -> duplicate suppression
        for existing in self._active_alerts.values():
            if existing["vehicle_id"] == vid and existing["category"] == cat and existing["severity"] == sev:
                existing["occurrence_count"] += 1
                existing["recurring_fault"] = existing["occurrence_count"] >= 3
                existing["last_seen_at"] = utc_now_iso()
                existing["message"] = fault["detection_reason"]
                return existing

        last_fired = self._alert_cooldown.get(key, 0.0)
        alert_id = f"alt-{vid.lower()}-{cat[:6]}-{uuid.uuid4().hex[:5]}"
        alert = {
            "alert_id": alert_id,
            "vehicle_id": vid,
            "category": cat,
            "severity": sev,
            "title": title or f"{vid}: {cat.replace('_', ' ').title()}",
            "message": fault["detection_reason"],
            "recommended_action": fault["recommended_action"],
            "observed_measurements": fault["observed_measurements"],
            "created_at": utc_now_iso(),
            "last_seen_at": utc_now_iso(),
            "status": "open",
            "acknowledged": False,
            "occurrence_count": 1,
            "recurring_fault": False,
            "suppressed_since_last": (epoch - last_fired) < 10.0,
        }
        self._active_alerts[alert_id] = alert
        self._alert_cooldown[key] = epoch
        return alert

    def ingest_processed_event(self, processed_event: dict[str, Any]) -> dict[str, Any]:
        """Compute Phase 2-5 derived metrics, battery analytics, charging plans, and faults."""
        with self._lock:
            vid = processed_event["vehicle_id"]
            ts = processed_event["timestamp"]
            epoch = _iso_to_epoch(ts)
            rated_kwh = float(processed_event.get("battery_capacity_kwh") or self.user_controls["rated_capacity_kwh"])
            soh_pct = float(processed_event["soh"])
            soc_pct = float(processed_event["soc"])
            usable_kwh = round(rated_kwh * (soh_pct / 100.0), 2)

            quality, hist_slice = self._insert_ordered_sample(vid, epoch, processed_event)
            points_soc = [(_iso_to_epoch(e["timestamp"]), float(e["soc"])) for e in hist_slice[-15:]]
            points_temp = [(_iso_to_epoch(e["timestamp"]), float(e["temperature"])) for e in hist_slice[-15:]]
            volts_recent = [float(e["voltage"]) for e in hist_slice[-15:]]
            energies = [float(e["energy_consumption"]) for e in hist_slice[-15:]]

            volt = float(processed_event["voltage"])
            curr = float(processed_event["current"])
            temp_c = float(processed_event["temperature"])
            batt_pwr = round((volt * curr) / 1000.0, 3)
            avg_eff = round(sum(energies) / len(energies), 2) if energies else float(processed_event["energy_consumption"])
            est_range = round((usable_kwh * (soc_pct / 100.0)) / max(10.0, avg_eff) * 100.0, 1)
            soc_rate = _slope_per_min(points_soc)
            temp_rate = _slope_per_min(points_temp)
            v_span = round(max(volts_recent) - min(volts_recent), 2) if len(volts_recent) >= 2 else 0.0
            v_std = round(statistics.pstdev(volts_recent), 2) if len(volts_recent) >= 2 else 0.0

            session = self._update_charging_session(vid, epoch, processed_event, usable_kwh)

            derived = {
                "battery_power_kw": batt_pwr,
                "energy_consumption_rate_kwh_100km": avg_eff,
                "estimated_remaining_range_km": est_range,
                "soc_change_rate_pct_per_min": soc_rate,
                "temperature_trend_c_per_min": temp_rate,
                "temperature_direction": (
                    "rising" if (temp_rate or 0.0) > 0.35 else ("cooling" if (temp_rate or 0.0) < -0.35 else "stable")
                ),
                "charging_session_duration_sec": session["duration_sec"],
                "voltage_variation_v": v_span,
                "voltage_stddev_v": v_std,
                "data_quality_status": quality,
            }

            # Phase 3 Battery Health & RUL
            cycles = int(processed_event.get("cycle_count") or 300)
            soh_thresh = float(self.user_controls["soh_threshold_pct"])
            deg_per_100_cycles = round(max(0.8, 1.4 + max(0.0, temp_c - 32.0) * 0.08 + (0.6 if float(processed_event["charging_power"]) >= 30.0 else 0.0)), 2)
            headroom_pct = max(0.0, soh_pct - soh_thresh)
            rem_cycles = int((headroom_pct / max(0.2, deg_per_100_cycles)) * 100)
            rem_months = round(max(1.0, rem_cycles / 14.0), 1)
            rul_conf = round(min(0.82, 0.45 + min(30, len(hist_slice)) * 0.01), 2)

            # Cell monitoring — strictly never fabricate cells from pack voltage
            raw_cells = processed_event.get("cell_voltages")
            if isinstance(raw_cells, list) and raw_cells:
                c_min = min(raw_cells)
                c_max = max(raw_cells)
                c_med = statistics.median(raw_cells)
                spread_mv = round((c_max - c_min) * 1000.0, 1)
                abn_idx = [i for i, cv in enumerate(raw_cells) if abs(cv - c_med) >= 0.035]
                cell_info: dict[str, Any] = {
                    "available": True,
                    "cell_count": len(raw_cells),
                    "cell_voltages": raw_cells,
                    "min_v": round(c_min, 4),
                    "max_v": round(c_max, 4),
                    "spread_mv": spread_mv,
                    "abnormal_cell_indices": abn_idx,
                    "imbalance_status": (
                        "critical" if spread_mv >= self.cfg.cell_imbalance_crit_v * 1000 else (
                            "warning" if spread_mv >= self.cfg.cell_imbalance_warn_v * 1000 else "balanced"
                        )
                    ),
                }
            else:
                cell_info = {
                    "available": False,
                    "status": "unavailable_pack_telemetry_only",
                    "note": "Pack-level telemetry only; cell voltages are never fabricated from pack voltage.",
                }

            battery_health = {
                "condition_class": classify_soh_condition(soh_pct),
                "rated_capacity_kwh": rated_kwh,
                "estimated_usable_capacity_kwh": usable_kwh,
                "soh_uncertainty_pct": 2.5 if "cycle_count" in processed_event else 4.0,
                "cycle_count": cycles,
                "degradation_rate_pct_per_100_cycles": deg_per_100_cycles,
                "thermal_stress_level": "high" if temp_c >= 45.0 else ("moderate" if temp_c >= 38.0 else "low"),
                "rul": {
                    "threshold_soh_pct": soh_thresh,
                    "estimated_remaining_cycles": rem_cycles,
                    "estimated_remaining_months": rem_months,
                    "confidence": rul_conf,
                    "prediction_type": "simulated_model_estimate",
                    "contributing_factors": [
                        f"Reported BMS SOH {soh_pct}% vs threshold {soh_thresh}%",
                        f"Operating temp {temp_c} C (thermal wear multiplier)",
                        f"Estimated cycle count {cycles}",
                    ],
                },
                "model_note": SOH_CONDITION_NOTE,
            }

            faults, risk = self._detect_faults_and_risk(vid, processed_event, derived, cell_info, quality, hist_slice, epoch)
            charging_rec = self._build_charging_recommendation(vid, processed_event, soh_pct, usable_kwh, faults)

            # Maintenance prediction envelope
            risk_score = risk["total_risk_score"]
            urgency = "CRITICAL" if risk_score >= 60 or any(f["severity"] == "CRITICAL" for f in faults) else (
                "HIGH" if risk_score >= 38 else ("MEDIUM" if risk_score >= 20 else "LOW")
            )
            maintenance = {
                "vehicle_id": vid,
                "timestamp": ts,
                "urgency": urgency,
                "risk_score": risk_score,
                "fault_count_session": self._fault_counts.get(vid, 0),
                "recommended_service": faults[0]["recommended_action"] if faults else "Routine inspection on schedule.",
                "reasons": [f["detection_reason"] for f in faults] or [f"Battery health condition: {battery_health['condition_class']}"],
            }

            vehicle_bundle = {
                "vehicle_id": vid,
                "scenario": processed_event.get("scenario"),
                "synthetic": processed_event.get("synthetic", True),
                "source_telemetry": processed_event,
                "derived": derived,
                "battery_health": battery_health,
                "cell_monitoring": cell_info,
                "charging_session": session,
                "charging_recommendation": charging_rec,
                "risk": risk,
                "maintenance": maintenance,
                "recent_faults": faults,
            }
            self._latest_state[vid] = vehicle_bundle

            # Outbound Kafka envelopes for downstream routing (Phase 5 §6)
            return {
                "vehicle_bundle": vehicle_bundle,
                "warning_alerts": [f for f in faults if f["severity"] == "WARNING"],
                "critical_alerts": [f for f in faults if f["severity"] == "CRITICAL"],
                "charging_recommendation": charging_rec,
                "maintenance_prediction": maintenance,
            }

    def snapshot_for_ui(self, window_minutes: int = 15) -> dict[str, Any]:
        """Return bounded, secret-free analytics snapshot for dashboard and AI assistant."""
        with self._lock:
            now_ep = datetime.now(timezone.utc).timestamp()
            cutoff = now_ep - max(1, window_minutes) * 60.0
            histories: dict[str, list[dict[str, Any]]] = {}
            for vid, buf in self._history.items():
                pts = [
                    {
                        "timestamp": e["timestamp"],
                        "soc": e["soc"],
                        "soh": e["soh"],
                        "temperature": e["temperature"],
                        "voltage": e["voltage"],
                        "current": e["current"],
                        "energy_consumption": e["energy_consumption"],
                    }
                    for ep, e in buf
                    if ep >= cutoff
                ]
                histories[vid] = pts[-self._max_history:]

            vehicles = [self._latest_state[k] for k in sorted(self._latest_state.keys())]
            avg_soc = round(sum(v["source_telemetry"]["soc"] for v in vehicles) / len(vehicles), 1) if vehicles else 0.0
            avg_soh = round(sum(v["source_telemetry"]["soh"] for v in vehicles) / len(vehicles), 1) if vehicles else 0.0
            avg_risk = sum(v["risk"]["total_risk_score"] for v in vehicles) / len(vehicles) if vehicles else 0.0
            fleet_health = round(max(0.0, min(100.0, avg_soh - avg_risk * 0.25)), 1) if vehicles else 0.0

            open_alerts = sorted(
                self._active_alerts.values(),
                key=lambda a: (0 if a["severity"] == "CRITICAL" else (1 if a["severity"] == "WARNING" else 2), a["last_seen_at"]),
            )
            maint_queue = sorted(
                (v["maintenance"] for v in vehicles),
                key=lambda m: m["risk_score"],
                reverse=True,
            )
            return {
                "vehicles": {v["vehicle_id"]: v for v in vehicles},
                "histories": histories,
                "summary": {
                    "total_vehicles": len(vehicles),
                    "active_vehicles": len(vehicles),
                    "average_soc": avg_soc,
                    "average_soh": avg_soh,
                    "active_charging_sessions": sum(1 for s in self._sessions.values() if s["status"] == "active"),
                    "critical_alerts_count": sum(1 for a in open_alerts if a["severity"] == "CRITICAL"),
                    "fleet_health_score": fleet_health,
                },
                "active_alerts": open_alerts,
                "alert_history": list(self._alert_history),
                "fault_distribution": dict(self._fault_distribution),
                "maintenance_queue": maint_queue,
                "maintenance_history": list(self._maintenance_history),
                "completed_charging_sessions": list(self._completed_sessions),
                "recent_anomalies": list(self._recent_anomalies),
                "user_controls": {**self.user_controls, "tariff": dict(self.user_controls["tariff"])},
            }

# --- assistant.py ---
"""Phase 7 Explainable AI Decision Intelligence Assistant."""


import json
import urllib.request
from typing import Any



def _find_target_vehicle(question: str, vehicles: dict[str, dict[str, Any]], context_vid: str | None) -> str | None:
    upper = question.upper()
    for vid in sorted(vehicles.keys()):
        if vid in upper:
            return vid
    if context_vid and context_vid in vehicles:
        return context_vid
    return None


def _build_structured_recommendation(vehicles: dict[str, dict[str, Any]], focus_vid: str | None) -> dict[str, Any]:
    if not vehicles:
        return {
            "vehicle_id": "FLEET",
            "problem_or_opportunity": "No live streaming telemetry ingested yet.",
            "evidence": ["Active vehicles = 0"],
            "recommended_action": "Start simulator/Condense pipeline and wait for processed telemetry events.",
            "expected_benefit": "Enables live telemetry-backed battery and charging decisions.",
            "priority": "INFO",
            "confidence": "N/A",
        }
    target = vehicles[focus_vid] if focus_vid and focus_vid in vehicles else max(
        vehicles.values(), key=lambda v: v["risk"]["total_risk_score"]
    )
    rec = target["charging_recommendation"]
    src = target["source_telemetry"]
    maint = target["maintenance"]
    return {
        "vehicle_id": target["vehicle_id"],
        "problem_or_opportunity": maint["reasons"][0],
        "evidence": [
            f"SOC={src['soc']}%, SOH={src['soh']}%, Temp={src['temperature']} C, Voltage={src['voltage']} V",
            f"Heuristic Risk Index={target['risk']['total_risk_score']}/100 ({maint['urgency']})",
        ],
        "recommended_action": rec["explanations"][0] if rec["explanations"] else maint["recommended_service"],
        "expected_benefit": (
            f"Mitigates thermal/fault escalation and saves {rec['currency']} {rec['potential_savings']} on off-peak charging."
        ),
        "priority": maint["urgency"],
        "confidence": f"{target['battery_health']['rul']['confidence']} (simulated model estimate)",
    }


def _optional_llm_narrative(
    cfg: AppConfig, question: str, facts: dict[str, Any]
) -> tuple[str | None, dict[str, Any]]:
    """Optional server-side LLM explanation with strict timeouts and safe fallback status."""
    if not cfg.llm_api_key:
        return None, {"provider": "deterministic_rule_engine", "used_llm": False, "fallback_reason": None}

    prompt = (
        "You are EVision AI Assistant. Summarize ONLY the provided verified telemetry facts "
        "in 3 concise sentences without inventing any numbers.\n"
        f"Question: {question}\nFacts: {json.dumps(facts)}"
    )
    provider = cfg.llm_provider.lower()
    timeout = cfg.llm_timeout_sec
    try:
        if provider == "gemini":
            url = (
                f"https://generativelanguage.googleapis.com/v1beta/models/"
                f"{cfg.llm_model}:generateContent?key={cfg.llm_api_key}"
            )
            body = json.dumps({"contents": [{"parts": [{"text": prompt}]}]}).encode("utf-8")
            req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
                return text, {"provider": provider, "model": cfg.llm_model, "used_llm": True, "fallback_reason": None}
        if provider in ("openai", "openai_compatible"):
            base = cfg.llm_base_url or "https://api.openai.com/v1"
            url = f"{base}/chat/completions"
            body = json.dumps({
                "model": cfg.llm_model,
                "messages": [{"role": "user", "content": prompt}],
                "temperature": 0.2,
            }).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=body,
                headers={"Content-Type": "application/json", "Authorization": f"Bearer {cfg.llm_api_key}"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                text = data["choices"][0]["message"]["content"].strip()
                return text, {"provider": provider, "model": cfg.llm_model, "used_llm": True, "fallback_reason": None}
        return None, {
            "provider": provider,
            "used_llm": False,
            "fallback_reason": f"Unsupported LLM_PROVIDER '{provider}'; reverted to deterministic engine.",
        }
    except Exception as exc:
        err_kind = type(exc).__name__
        return None, {
            "provider": provider,
            "model": cfg.llm_model,
            "used_llm": False,
            "fallback_reason": f"LLM request failed ({err_kind}); reverted to deterministic engine.",
        }


def answer_fleet_question(
    cfg: AppConfig,
    question: str,
    intel_snapshot: dict[str, Any],
    monitor_snapshot: dict[str, Any],
    context_vehicle_id: str | None = None,
) -> dict[str, Any]:
    """Answer user fleet questions strictly from live telemetry with full provenance."""
    vehicles: dict[str, dict[str, Any]] = intel_snapshot.get("vehicles", {})
    alerts = intel_snapshot.get("active_alerts", [])
    q = question.strip().lower()
    explicit_vid = _find_target_vehicle(question, vehicles, context_vehicle_id)

    if not vehicles:
        return {
            "question": question,
            "answer": "No live vehicle telemetry has arrived yet. Verify the Condense pipeline/simulator is running; I will not fabricate readings.",
            "provenance": {
                "measured_telemetry": {},
                "calculated_metrics": {},
                "rule_based_recommendations": [],
                "ml_statistical_predictions": [],
                "explanation_mode": "deterministic_rule_engine",
                "llm_status": {"provider": "deterministic_rule_engine", "used_llm": False, "fallback_reason": None},
            },
            "structured_recommendation": _build_structured_recommendation(vehicles, None),
        }

    lowest_soh_v = min(vehicles.values(), key=lambda v: v["source_telemetry"]["soh"])
    lowest_soc_v = min(vehicles.values(), key=lambda v: v["source_telemetry"]["soc"])
    highest_risk_v = max(vehicles.values(), key=lambda v: v["risk"]["total_risk_score"])
    hottest_v = max(vehicles.values(), key=lambda v: v["source_telemetry"]["temperature"])

    if "lowest battery health" in q or "battery health" in q or "soh" in q or "degrad" in q:
        chosen = vehicles.get(explicit_vid) if ("degrad" in q and explicit_vid) else lowest_soh_v
        src = chosen["source_telemetry"]
        bh = chosen["battery_health"]
        summary_text = (
            f"{chosen['vehicle_id']} battery health is {src['soh']}% SOH "
            f"(condition: {bh['condition_class']}, estimated degradation rate {bh['degradation_rate_pct_per_100_cycles']}%/100 cycles, "
            f"usable capacity {bh['estimated_usable_capacity_kwh']} kWh vs {bh['rated_capacity_kwh']} kWh rated, "
            f"simulated RUL ~{bh['rul']['estimated_remaining_cycles']} cycles / {bh['rul']['estimated_remaining_months']} months "
            f"to {bh['rul']['threshold_soh_pct']}% SOH)."
        )
    elif "charge first" in q or "charging first" in q or "needs charging" in q or "low battery" in q or ("soc" in q and "target" not in q):
        chosen = lowest_soc_v
        src = chosen["source_telemetry"]
        drv = chosen["derived"]
        rec = chosen["charging_recommendation"]
        summary_text = (
            f"{chosen['vehicle_id']} should charge first with {src['soc']}% SOC "
            f"(~{drv['estimated_remaining_range_km']} km remaining range). Recommendation: {rec['action']} "
            f"in {rec['optimal_window']} (~{rec['estimated_duration_min']} min, est. off-peak cost {rec['currency']} {rec['estimated_cost_off_peak']})."
        )
    elif "overheat" in q or "temperature" in q or "thermal" in q:
        chosen = vehicles.get(explicit_vid) if explicit_vid else hottest_v
        src = chosen["source_telemetry"]
        drv = chosen["derived"]
        summary_text = (
            f"{chosen['vehicle_id']} pack temperature is {src['temperature']} C (trend: {drv['temperature_trend_c_per_min']} C/min, "
            f"{drv['temperature_direction']}) under {src['current']} A load at {src['speed']} km/h. "
            f"Charging is gated: safe_to_charge={chosen['charging_recommendation']['safe_to_charge']}."
        )
    elif "cost" in q or "tariff" in q or "schedule" in q or "charging recommendation" in q or "best charging" in q:
        chosen = vehicles.get(explicit_vid) if explicit_vid else lowest_soc_v
        rec = chosen["charging_recommendation"]
        summary_text = (
            f"Best charging plan for {chosen['vehicle_id']} (action: {rec['action']}, target {rec['recommended_target_soc']}% SOC, "
            f"departure {rec.get('departure_hour', 7):02d}:00): {rec['optimal_window']}. Off-peak cost is "
            f"{rec['currency']} {rec['estimated_cost_off_peak']} vs peak {rec['currency']} {rec['estimated_cost_peak']} "
            f"(saves {rec['currency']} {rec['potential_savings']}, est. {rec['estimated_duration_min']} min at "
            f"{rec['recommended_power_kw']} kW). Uses configured synthetic tariffs."
        )
    elif "maintenance" in q or "risk" in q:
        chosen = vehicles.get(explicit_vid) if (explicit_vid and "highest" not in q and "first" not in q) else highest_risk_v
        src = chosen["source_telemetry"]
        m = chosen["maintenance"]
        summary_text = (
            f"{chosen['vehicle_id']} carries the highest risk index ({chosen['risk']['total_risk_score']}/100, urgency={m['urgency']}). "
            f"Evidence: Temp {src['temperature']} C, SOH {src['soh']}%, Voltage {src['voltage']} V, Current {src['current']} A. "
            f"Recommended maintenance: {m['recommended_service']}"
        )
    elif "over time" in q or "history" in q or "trend" in q:
        chosen = vehicles.get(explicit_vid) if explicit_vid else lowest_soh_v
        pts = intel_snapshot.get("histories", {}).get(chosen["vehicle_id"], [])
        summary_text = (
            f"{chosen['vehicle_id']} has {len(pts)} recorded points in the active window: "
            f"current SOC {chosen['source_telemetry']['soc']}% (rate {chosen['derived']['soc_change_rate_pct_per_min']}%/min), "
            f"SOH {chosen['source_telemetry']['soh']}%, RUL model degradation rate "
            f"{chosen['battery_health']['degradation_rate_pct_per_100_cycles']}% per 100 cycles."
        )
    elif explicit_vid:
        chosen = vehicles[explicit_vid]
        src = chosen["source_telemetry"]
        summary_text = (
            f"{chosen['vehicle_id']} ({chosen.get('scenario', 'live')}) last reported at {src['timestamp']}: "
            f"SOC {src['soc']}%, SOH {src['soh']}% ({chosen['battery_health']['condition_class']}), "
            f"Temp {src['temperature']} C, Voltage {src['voltage']} V, Current {src['current']} A, "
            f"Risk {chosen['risk']['total_risk_score']}/100."
        )
    else:
        chosen = highest_risk_v
        summary = intel_snapshot["summary"]
        summary_text = (
            f"Fleet status ({summary['active_vehicles']} active vehicles, avg SOC {summary['average_soc']}%, "
            f"avg SOH {summary['average_soh']}%, fleet health score {summary['fleet_health_score']}, "
            f"{len(alerts)} active alerts): highest risk is {highest_risk_v['vehicle_id']} ({highest_risk_v['risk']['total_risk_score']}/100), "
            f"lowest SOC is {lowest_soc_v['vehicle_id']} ({lowest_soc_v['source_telemetry']['soc']}%)."
        )

    src = chosen["source_telemetry"]
    facts_bundle = {
        "vehicle_id": chosen["vehicle_id"],
        "measured": {
            "timestamp": src["timestamp"],
            "soc": src["soc"],
            "soh": src["soh"],
            "voltage": src["voltage"],
            "current": src["current"],
            "temperature": src["temperature"],
            "charging_status": src["charging_status"],
            "charging_power": src["charging_power"],
        },
        "calculated": {
            **chosen["derived"],
            "risk_score": chosen["risk"]["total_risk_score"],
            "charging_recommendation": chosen["charging_recommendation"],
        },
        "ml_simulated": chosen["battery_health"]["rul"],
    }
    llm_text, llm_status = _optional_llm_narrative(cfg, question, facts_bundle)
    final_answer = llm_text or summary_text

    return {
        "question": question,
        "answer": final_answer,
        "stream_context": {
            "connection_status": monitor_snapshot.get("connection_status"),
            "active_vehicles": monitor_snapshot.get("active_vehicles", []),
        },
        "provenance": {
            "measured_telemetry": facts_bundle["measured"],
            "calculated_metrics": facts_bundle["calculated"],
            "rule_based_recommendations": chosen["charging_recommendation"]["explanations"],
            "ml_statistical_predictions": [
                chosen["battery_health"]["rul"],
                *[f for f in chosen["recent_faults"] if "z-score" in f["detection_reason"].lower()],
            ],
            "explanation_mode": "llm_assisted" if llm_text else "deterministic_rule_engine",
            "llm_status": llm_status,
        },
        "structured_recommendation": _build_structured_recommendation(vehicles, chosen["vehicle_id"]),
    }

# --- ui_template.py ---
"""Self-contained Phase 6-9 EVision AI industrial 8-page dashboard UI."""


_CSS = r"""
:root {
  --bg: #05080d;
  --bg-2: rgba(13, 20, 31, 0.88);
  --card: rgba(17, 26, 40, 0.86);
  --card-solid: #111a28;
  --border: rgba(56, 86, 120, 0.36);
  --border-hi: rgba(0, 212, 255, 0.45);
  --cyan: #00d4ff;
  --emerald: #10b981;
  --amber: #f59e0b;
  --red: #ef4444;
  --violet: #a855f7;
  --text: #f8fafc;
  --muted: #94a3b8;
  --spring: cubic-bezier(0.22, 1, 0.36, 1);
}
* { box-sizing: border-box; font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }
html, body { margin: 0; min-height: 100%; background: var(--bg); color: var(--text); overflow-x: hidden; }
::-webkit-scrollbar { width: 7px; height: 7px; }
::-webkit-scrollbar-track { background: #070b12; }
::-webkit-scrollbar-thumb { background: rgba(56, 86, 120, 0.55); border-radius: 999px; }
::-webkit-scrollbar-thumb:hover { background: rgba(0, 212, 255, 0.55); }

#bg-canvas { position: fixed; inset: 0; width: 100%; height: 100%; z-index: 0; pointer-events: none; opacity: 0.85; transition: opacity .3s ease; }
.aurora-layer { position: fixed; inset: 0; z-index: 0; pointer-events: none; overflow: hidden; }
.aurora-blob { position: absolute; border-radius: 999px; filter: blur(95px); opacity: 0.22; animation: auroraDrift 18s ease-in-out infinite alternate; }
.aurora-blob.a { width: 520px; height: 520px; top: -140px; left: 8%; background: radial-gradient(circle, rgba(0, 212, 255, 0.55), transparent 70%); }
.aurora-blob.b { width: 460px; height: 460px; bottom: -160px; right: 6%; background: radial-gradient(circle, rgba(16, 185, 129, 0.42), transparent 70%); animation-delay: -7s; }
.aurora-blob.c { width: 340px; height: 340px; top: 38%; left: 52%; background: radial-gradient(circle, rgba(168, 85, 247, 0.24), transparent 72%); animation-delay: -12s; }
@keyframes auroraDrift {
  0% { transform: translate3d(0, 0, 0) scale(1); }
  100% { transform: translate3d(40px, -28px, 0) scale(1.12); }
}
body.fx-off #bg-canvas, body.fx-off .aurora-layer { opacity: 0.08; animation: none !important; }
body.fx-off * { animation-duration: 0.01ms !important; transition-duration: 0.01ms !important; }

.app { position: relative; z-index: 1; display: flex; min-height: 100vh; }

.sidebar {
  width: 252px;
  background: linear-gradient(180deg, rgba(11, 17, 27, 0.94), rgba(8, 12, 20, 0.97));
  backdrop-filter: blur(14px);
  border-right: 1px solid var(--border);
  display: flex;
  flex-direction: column;
  transition: width .24s var(--spring);
  flex-shrink: 0;
}
.sidebar.collapsed { width: 70px; }
.sidebar-head { padding: 15px 14px; display: flex; align-items: center; justify-content: space-between; border-bottom: 1px solid var(--border); gap: 8px; }
.brand-wrap { display: flex; align-items: center; gap: 11px; min-width: 0; }
.brand-orb {
  position: relative; width: 12px; height: 12px; border-radius: 50%;
  background: var(--cyan); box-shadow: 0 0 14px var(--cyan); flex-shrink: 0;
}
.brand-orb::after {
  content: ""; position: absolute; inset: -4px; border-radius: 50%;
  border: 1px solid rgba(0, 212, 255, 0.55); animation: sonar 2.4s ease-out infinite;
}
@keyframes sonar { 0% { transform: scale(0.8); opacity: 0.9; } 100% { transform: scale(2.1); opacity: 0; } }

.shiny-text {
  background: linear-gradient(110deg, #f8fafc 30%, #00d4ff 48%, #a5f3fc 52%, #f8fafc 70%);
  background-size: 220% 100%;
  -webkit-background-clip: text;
  background-clip: text;
  color: transparent;
  animation: shineSweep 5.5s linear infinite;
}
@keyframes shineSweep { 0% { background-position: 180% 0; } 100% { background-position: -40% 0; } }

.brand-title { font-weight: 800; font-size: 15.5px; letter-spacing: -0.02em; white-space: nowrap; }
.brand-sub { font-size: 10.5px; color: var(--muted); white-space: nowrap; letter-spacing: 0.02em; }
.sidebar.collapsed .brand-text, .sidebar.collapsed .nav-label, .sidebar.collapsed .nav-badge, .sidebar.collapsed .side-foot-text { display: none; }

.nav { padding: 10px; display: flex; flex-direction: column; gap: 4px; flex: 1; }
.nav-btn {
  position: relative; overflow: hidden;
  display: flex; align-items: center; gap: 10px; width: 100%;
  background: transparent; color: var(--muted); border: 1px solid transparent;
  padding: 9px 11px; border-radius: 9px; cursor: pointer; font-size: 13px; text-align: left;
  transition: transform .18s var(--spring), background .2s ease, border-color .2s ease, color .2s ease;
}
.nav-btn:hover { background: rgba(0, 212, 255, 0.08); color: var(--text); transform: translateX(2px); }
.nav-btn.active {
  background: linear-gradient(90deg, rgba(0, 212, 255, 0.16), rgba(0, 212, 255, 0.04));
  border-color: rgba(0, 212, 255, 0.42);
  color: var(--cyan); font-weight: 600;
  box-shadow: inset 3px 0 0 var(--cyan), 0 4px 16px rgba(0, 212, 255, 0.08);
}
.nav-ico { width: 20px; text-align: center; font-family: ui-monospace, monospace; font-size: 11.5px; flex-shrink: 0; opacity: 0.85; }
.nav-badge {
  margin-left: auto; font-size: 10.5px; font-weight: 700; padding: 1px 7px; border-radius: 999px;
  background: rgba(239, 68, 68, 0.22); border: 1px solid rgba(239, 68, 68, 0.48); color: #fca5a5;
  display: none;
}
.nav-badge.show { display: inline-block; }
.side-foot { padding: 12px 14px; border-top: 1px solid var(--border); font-size: 11px; color: var(--muted); }

.main { flex: 1; display: flex; flex-direction: column; min-width: 0; }
.topbar {
  background: rgba(11, 17, 27, 0.82);
  backdrop-filter: blur(14px);
  border-bottom: 1px solid var(--border);
  padding: 10px 18px;
  display: flex; flex-wrap: wrap; gap: 9px; align-items: center; justify-content: space-between;
  position: sticky; top: 0; z-index: 25;
}
.top-left, .top-right { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; }
input, select {
  background: rgba(5, 8, 13, 0.86); border: 1px solid var(--border); color: var(--text);
  border-radius: 8px; padding: 6px 10px; font-size: 12.5px;
  transition: border-color .2s ease, box-shadow .2s ease;
}
input:focus, select:focus { outline: none; border-color: var(--cyan); box-shadow: 0 0 0 3px rgba(0, 212, 255, 0.14); }

.btn {
  position: relative; overflow: hidden;
  background: rgba(20, 30, 46, 0.92); border: 1px solid var(--border); color: var(--text);
  padding: 6.5px 12px; border-radius: 8px; font-size: 12.5px; cursor: pointer; font-weight: 500;
  transition: transform .16s var(--spring), border-color .18s ease, box-shadow .2s ease, color .18s ease, background .18s ease;
  user-select: none;
}
.btn:hover:not(:disabled) { border-color: var(--cyan); color: var(--cyan); transform: translateY(-1px); box-shadow: 0 6px 18px rgba(0, 212, 255, 0.12); }
.btn:active:not(:disabled) { transform: scale(0.96); }
.btn:disabled { opacity: 0.45; cursor: not-allowed; }
.btn.primary { background: rgba(0, 212, 255, 0.14); border-color: rgba(0, 212, 255, 0.5); color: var(--cyan); }
.btn.emerald { background: rgba(16, 185, 129, 0.14); border-color: rgba(16, 185, 129, 0.5); color: var(--emerald); }
.btn.amber { background: rgba(245, 158, 11, 0.14); border-color: rgba(245, 158, 11, 0.5); color: var(--amber); }
.btn.red { background: rgba(239, 68, 68, 0.14); border-color: rgba(239, 68, 68, 0.5); color: var(--red); }
.ripple {
  position: absolute; border-radius: 50%; background: rgba(0, 212, 255, 0.38);
  transform: scale(0); animation: rippleAnim .52s ease-out forwards; pointer-events: none;
}
@keyframes rippleAnim { to { transform: scale(3.4); opacity: 0; } }

.seg-bar { display: inline-flex; background: rgba(5, 8, 13, 0.85); border: 1px solid var(--border); border-radius: 8px; padding: 2px; gap: 2px; }
.seg-btn {
  background: transparent; border: none; color: var(--muted); padding: 4px 8px; border-radius: 6px;
  font-size: 11.5px; font-weight: 600; cursor: pointer; font-family: ui-monospace, monospace;
  transition: all .18s var(--spring);
}
.seg-btn:hover { color: var(--text); }
.seg-btn.active { background: rgba(0, 212, 255, 0.18); color: var(--cyan); box-shadow: inset 0 0 0 1px rgba(0, 212, 255, 0.4); }

.pill {
  display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px;
  font-size: 11px; border: 1px solid var(--border); background: rgba(6, 10, 16, 0.88);
  font-family: ui-monospace, monospace; letter-spacing: 0.02em;
}
.pill .status-dot { width: 7px; height: 7px; border-radius: 50%; background: currentColor; box-shadow: 0 0 8px currentColor; }
.pill.ok { border-color: rgba(16, 185, 129, 0.5); color: var(--emerald); }
.pill.warn { border-color: rgba(245, 158, 11, 0.5); color: var(--amber); }
.pill.bad { border-color: rgba(239, 68, 68, 0.55); color: var(--red); }
.pill.cyan { border-color: rgba(0, 212, 255, 0.45); color: var(--cyan); }

@keyframes bellShake { 0%,100%{transform:rotate(0)} 20%{transform:rotate(12deg)} 40%{transform:rotate(-10deg)} 60%{transform:rotate(7deg)} 80%{transform:rotate(-4deg)} }
.bell-shake { animation: bellShake .55s ease-in-out; }

.conn-banner {
  margin: 12px 18px 0; padding: 10px 14px; border-radius: 10px; font-size: 12.5px;
  display: flex; align-items: center; justify-content: space-between; gap: 10px;
  border: 1px solid rgba(245, 158, 11, 0.5); background: rgba(245, 158, 11, 0.1); color: #fde68a;
}
.conn-banner.error { border-color: rgba(239, 68, 68, 0.6); background: rgba(239, 68, 68, 0.12); color: #fecaca; }
.conn-banner.hidden { display: none; }

.content { padding: 18px; max-width: 1480px; width: 100%; margin: 0 auto; }
.page { display: none; }
.page.active { display: block; }
@keyframes pageSlideUp { from { opacity: 0; transform: translateY(10px); } to { opacity: 1; transform: translateY(0); } }
.page.page-enter .card { animation: pageSlideUp .28s var(--spring) both; }
.page.page-enter .kpi-grid .card:nth-child(2) { animation-delay: 25ms; }
.page.page-enter .kpi-grid .card:nth-child(3) { animation-delay: 50ms; }
.page.page-enter .kpi-grid .card:nth-child(4) { animation-delay: 75ms; }

.kpi-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(168px, 1fr)); gap: 12px; margin-bottom: 16px; }
.card-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(265px, 1fr)); gap: 14px; margin-bottom: 16px; }
.two-col { display: grid; grid-template-columns: repeat(auto-fit, minmax(380px, 1fr)); gap: 14px; margin-bottom: 16px; }

.card {
  position: relative; overflow: hidden;
  background: linear-gradient(165deg, rgba(20, 31, 46, 0.9), rgba(11, 17, 27, 0.94));
  backdrop-filter: blur(12px);
  border: 1px solid var(--border);
  border-radius: 12px; padding: 14px 16px;
  transition: border-color .22s ease, box-shadow .24s var(--spring), transform .24s var(--spring);
}
.card::before {
  content: ""; position: absolute; inset: 0; pointer-events: none; opacity: 0;
  background: radial-gradient(300px circle at var(--mx, -200px) var(--my, -200px), rgba(0, 212, 255, 0.13), transparent 65%);
  transition: opacity .25s ease;
}
.card:hover::before { opacity: 1; }
.card:hover { border-color: rgba(0, 212, 255, 0.42); box-shadow: 0 10px 30px rgba(0, 0, 0, 0.35); }
.card.selected { border-color: var(--cyan); box-shadow: 0 0 0 1px rgba(0, 212, 255, 0.3), 0 0 28px rgba(0, 212, 255, 0.14); }
.card.tilt-card { transform: perspective(900px) rotateX(var(--rx, 0deg)) rotateY(var(--ry, 0deg)) translateZ(0); will-change: transform; }

.hero-hud {
  display: grid; grid-template-columns: 1.4fr 1fr; gap: 16px; align-items: center;
  margin-bottom: 16px;
  background: linear-gradient(135deg, rgba(14, 24, 39, 0.94), rgba(8, 13, 22, 0.96));
  border: 1px solid rgba(0, 212, 255, 0.28);
}
.hero-hud::after {
  content: ""; position: absolute; inset: 0; pointer-events: none;
  background: linear-gradient(90deg, transparent 0%, rgba(0, 212, 255, 0.06) 50%, transparent 100%);
  transform: translateX(-100%); animation: gridScan 6.5s ease-in-out infinite;
}
@keyframes gridScan { 0%, 100% { transform: translateX(-100%); } 50% { transform: translateX(100%); } }
.pipeline-track { display: flex; flex-wrap: wrap; align-items: center; gap: 6px; margin-top: 10px; }
.pipe-node {
  display: inline-flex; align-items: center; gap: 5px; padding: 4px 9px; border-radius: 7px;
  font-size: 11px; font-family: ui-monospace, monospace;
  background: rgba(5, 8, 13, 0.85); border: 1px solid rgba(0, 212, 255, 0.28); color: #cbd5e1;
}
.pipe-arrow { color: var(--cyan); font-size: 11px; opacity: 0.75; }

.card-h { display: flex; justify-content: space-between; align-items: center; gap: 8px; margin-bottom: 10px; }
.card-title { font-size: 14px; font-weight: 600; margin: 0; letter-spacing: -0.01em; }
.kpi-lbl { font-size: 10.5px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.07em; }
.kpi-val { font-size: 24px; font-weight: 800; margin-top: 5px; font-variant-numeric: tabular-nums; transition: color .2s ease; }
.kpi-val.num-bump { color: var(--cyan); text-shadow: 0 0 14px rgba(0, 212, 255, 0.35); }
.kpi-sub { font-size: 11px; color: var(--muted); margin-top: 4px; font-family: ui-monospace, monospace; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.kv { display: grid; grid-template-columns: 1fr auto; gap: 6px 12px; font-size: 12.5px; }
.kv .k { color: var(--muted); }
.kv .v { font-weight: 600; font-variant-numeric: tabular-nums; text-align: right; }

table { width: 100%; border-collapse: collapse; font-size: 12.5px; }
th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid rgba(56, 86, 120, 0.28); }
th { color: var(--muted); font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.06em; }
tbody tr { transition: background .16s ease; }
tbody tr:hover { background: rgba(0, 212, 255, 0.05); }
@keyframes rowFlash { 0% { background: rgba(0, 212, 255, 0.22); } 100% { background: transparent; } }
tbody tr.row-flash { animation: rowFlash 1.1s ease-out; }

.chart-box { position: relative; width: 100%; height: 215px; background: rgba(5, 8, 13, 0.84); border: 1px solid var(--border); border-radius: 9px; padding: 8px; }
.chart-tooltip {
  position: absolute; pointer-events: none; z-index: 10; display: none;
  background: rgba(8, 13, 22, 0.96); border: 1px solid var(--cyan); border-radius: 7px;
  padding: 6px 9px; font-size: 11px; font-family: ui-monospace, monospace; color: var(--text);
  box-shadow: 0 8px 24px rgba(0, 0, 0, 0.55); white-space: nowrap;
}
.empty-box { border: 1px dashed var(--border); border-radius: 10px; padding: 28px; text-align: center; color: var(--muted); font-size: 13px; background: rgba(11, 17, 27, 0.72); }

.notif-drawer {
  position: fixed; right: 16px; top: 62px; width: 380px; max-height: 76vh; overflow: auto;
  background: rgba(12, 19, 30, 0.96); backdrop-filter: blur(16px);
  border: 1px solid var(--cyan); border-radius: 12px; padding: 14px; z-index: 50; display: none;
  box-shadow: 0 22px 48px rgba(0, 0, 0, 0.7);
}
.notif-drawer.open { display: block; animation: pageSlideUp .2s var(--spring); }

.chat-log { max-height: 360px; overflow-y: auto; display: flex; flex-direction: column; gap: 10px; margin-bottom: 12px; }
.msg { padding: 11px 13px; border-radius: 10px; border: 1px solid var(--border); background: rgba(6, 10, 16, 0.82); font-size: 13px; line-height: 1.55; animation: pageSlideUp .2s var(--spring); }
.msg.user { border-color: rgba(0, 212, 255, 0.45); background: rgba(0, 212, 255, 0.08); }
.thought-line { display: flex; align-items: center; gap: 8px; font-size: 11.5px; color: var(--cyan); font-family: ui-monospace, monospace; padding: 6px 0; }
.thought-dots span { display: inline-block; width: 5px; height: 5px; border-radius: 50%; background: var(--cyan); margin-right: 3px; animation: pulseDot 1s infinite ease-in-out; }
.thought-dots span:nth-child(2) { animation-delay: .15s; }
.thought-dots span:nth-child(3) { animation-delay: .3s; }
@keyframes pulseDot { 0%, 80%, 100% { opacity: 0.25; transform: scale(0.8); } 40% { opacity: 1; transform: scale(1.2); } }

pre { margin: 0; font-size: 11.5px; font-family: ui-monospace, monospace; background: rgba(5, 8, 13, 0.88); border: 1px solid var(--border); padding: 10px; border-radius: 8px; overflow-x: auto; color: #cbd5e1; }
.bar-track { height: 8px; border-radius: 999px; background: rgba(5, 8, 13, 0.9); border: 1px solid var(--border); overflow: hidden; }
.bar-fill { height: 100%; background: linear-gradient(90deg, var(--cyan), var(--emerald)); transition: width .35s var(--spring); }
.row-actions { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; }

.toast-stack { position: fixed; right: 18px; bottom: 18px; z-index: 60; display: flex; flex-direction: column; gap: 8px; max-width: 350px; pointer-events: none; }
.toast {
  pointer-events: auto; padding: 10px 14px; border-radius: 10px;
  background: rgba(12, 19, 30, 0.96); backdrop-filter: blur(12px);
  border: 1px solid var(--cyan); box-shadow: 0 12px 30px rgba(0, 0, 0, 0.55);
  font-size: 12.5px; animation: toastIn .24s var(--spring);
}
.toast.ok { border-color: rgba(16, 185, 129, 0.65); }
.toast.warn { border-color: rgba(245, 158, 11, 0.65); }
.toast.bad { border-color: rgba(239, 68, 68, 0.7); }
.toast-title { font-weight: 700; margin-bottom: 2px; }
.toast-sub { font-size: 11px; color: var(--muted); font-family: ui-monospace, monospace; }
@keyframes toastIn { from { opacity: 0; transform: translateX(24px) scale(0.95); } to { opacity: 1; transform: translateX(0) scale(1); } }

@media (max-width: 900px) { .hero-hud { grid-template-columns: 1fr; } }
@media (max-width: 780px) {
  .sidebar { width: 70px; }
  .sidebar .brand-text, .sidebar .nav-label, .sidebar .nav-badge, .sidebar .side-foot-text { display: none; }
  .two-col { grid-template-columns: 1fr; }
}
@media (prefers-reduced-motion: reduce) {
  #bg-canvas, .aurora-layer { display: none; }
  *, *::before, *::after { animation-duration: 0.01ms !important; transition-duration: 0.01ms !important; }
}
"""

_HTML_BODY = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>EVision AI — EV Battery & Charging Intelligence</title>
<style>__CSS__</style>
</head>
<body>
<canvas id="bg-canvas" aria-hidden="true"></canvas>
<div class="aurora-layer" aria-hidden="true">
  <div class="aurora-blob a"></div>
  <div class="aurora-blob b"></div>
  <div class="aurora-blob c"></div>
</div>

<div class="app">
  <aside id="sidebar" class="sidebar">
    <div class="sidebar-head">
      <div class="brand-wrap">
        <span class="brand-orb"></span>
        <div class="brand-text">
          <div class="brand-title shiny-text">EVision AI</div>
          <div class="brand-sub">EV Battery &amp; Charging Intelligence</div>
        </div>
      </div>
      <button class="btn" id="toggle-side" title="Toggle sidebar" aria-label="Toggle sidebar">&#9776;</button>
    </div>
    <nav class="nav" id="nav-list">
      <button class="nav-btn active" data-page="overview"><span class="nav-ico">01</span><span class="nav-label">Overview</span></button>
      <button class="nav-btn" data-page="fleet"><span class="nav-ico">02</span><span class="nav-label">Fleet Monitoring</span></button>
      <button class="nav-btn" data-page="battery"><span class="nav-ico">03</span><span class="nav-label">Battery Intelligence</span></button>
      <button class="nav-btn" data-page="charging"><span class="nav-ico">04</span><span class="nav-label">Charging Intelligence</span></button>
      <button class="nav-btn" data-page="maintenance"><span class="nav-ico">05</span><span class="nav-label">Predictive Maintenance</span><span id="nav-alert-badge" class="nav-badge">0</span></button>
      <button class="nav-btn" data-page="analytics"><span class="nav-ico">06</span><span class="nav-label">Analytics</span></button>
      <button class="nav-btn" data-page="assistant"><span class="nav-ico">07</span><span class="nav-label">AI Assistant</span></button>
      <button class="nav-btn" data-page="settings"><span class="nav-ico">08</span><span class="nav-label">Settings &amp; Demo</span></button>
    </nav>
    <div class="side-foot">
      <div class="side-foot-text">Synthetic Telemetry Only &bull; Condense Streaming</div>
    </div>
  </aside>

  <div class="main">
    <header class="topbar">
      <div class="top-left">
        <select id="global-vehicle" aria-label="Select vehicle"></select>
        <input id="global-search" type="search" placeholder="Search vehicles, alerts, faults..." aria-label="Global search" />
        <select id="window-filter" aria-label="Time filter" style="display:none">
          <option value="1">Last 1 minute</option>
          <option value="5">Last 5 minutes</option>
          <option value="15" selected>Last 15 minutes</option>
          <option value="60">Last 1 hour</option>
        </select>
        <div class="seg-bar" id="window-seg" role="group" aria-label="Time filter presets">
          <button type="button" class="seg-btn" data-win="1" onclick="setWindowPreset(1)">1m</button>
          <button type="button" class="seg-btn" data-win="5" onclick="setWindowPreset(5)">5m</button>
          <button type="button" class="seg-btn active" data-win="15" onclick="setWindowPreset(15)">15m</button>
          <button type="button" class="seg-btn" data-win="60" onclick="setWindowPreset(60)">1h</button>
        </div>
      </div>
      <div class="top-right">
        <span id="top-synth" class="pill cyan"><span class="status-dot"></span>SYNTHETIC</span>
        <span id="top-conn" class="pill warn"><span class="status-dot"></span>STREAM: INIT</span>
        <span id="top-sim" class="pill warn"><span class="status-dot"></span>SIM: CHECKING</span>
        <span id="top-sse" class="pill warn"><span class="status-dot"></span>SSE: INIT</span>
        <button id="fx-toggle" class="btn" onclick="toggleFx()" title="Toggle background and motion effects">FX: ON</button>
        <button id="notif-btn" class="btn">Alerts (<span id="notif-count">0</span>)</button>
        <button id="settings-shortcut" class="btn">Settings</button>
      </div>
    </header>

    <div id="conn-banner" class="conn-banner">
      <span id="conn-banner-text">Connecting to EVision AI Condense streaming backend...</span>
      <button class="btn" onclick="retryConnection()">Retry Now</button>
    </div>

    <div id="notif-drawer" class="notif-drawer" role="dialog" aria-label="Notification Center">
      <div class="card-h">
        <strong>Active Alerts</strong>
        <button class="btn" id="close-notif">Close</button>
      </div>
      <div id="notif-list"></div>
    </div>

    <main class="content">
      <!-- 1. OVERVIEW -->
      <section id="page-overview" class="page active">
        <div id="ov-hero" class="card hero-hud"></div>
        <div class="kpi-grid" id="overview-kpis"></div>
        <div class="two-col">
          <div class="card">
            <div class="card-h"><h2 class="card-title">Fleet SOC Trend</h2><span id="ov-win" class="pill cyan">15m window</span></div>
            <div id="ov-chart-soc" class="chart-box"></div>
          </div>
          <div class="card">
            <div class="card-h"><h2 class="card-title">Battery Condition Distribution</h2><span class="pill ok">Estimated SOH Classes</span></div>
            <div id="ov-dist"></div>
            <div style="margin-top:14px">
              <div class="card-h"><h2 class="card-title">Recent Alerts</h2><span class="pill warn">Live Suppression</span></div>
              <div id="ov-alerts"></div>
            </div>
          </div>
        </div>
        <div class="card">
          <div class="card-h"><h2 class="card-title">Fleet Condition &amp; Stream Summary</h2><span class="pill cyan">Processed Stream</span></div>
          <div style="overflow-x:auto">
            <table>
              <thead><tr><th>Vehicle</th><th>Profile</th><th>SOC</th><th>SOH / Class</th><th>Temp</th><th>Voltage / Current</th><th>Range</th><th>Risk</th><th>Action</th></tr></thead>
              <tbody id="ov-table"></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- 2. FLEET MONITORING -->
      <section id="page-fleet" class="page">
        <div class="card" style="margin-bottom:14px">
          <div class="card-h">
            <h2 class="card-title">Simulator &amp; Ingestion Controls</h2>
            <div class="row-actions" id="sim-controls-row"></div>
          </div>
          <div class="row-actions" style="margin-bottom:8px" id="sim-scenario-row">
            <select id="ctrl-target-vid" aria-label="Target vehicle">
              <option value="EV_001">EV_001</option>
              <option value="EV_002" selected>EV_002</option>
              <option value="EV_003">EV_003</option>
              <option value="EV_004">EV_004</option>
              <option value="EV_005">EV_005</option>
            </select>
            <select id="ctrl-scenario" aria-label="Scenario preset">
              <option value="overheating">Thermal Stress / Overheating</option>
              <option value="voltage_drop">Voltage Drop</option>
              <option value="excessive_current">Excessive Current</option>
              <option value="cell_imbalance">Cell Imbalance</option>
              <option value="low_battery">Low Battery</option>
              <option value="degraded">Degraded Battery</option>
              <option value="charging">Active Charging</option>
              <option value="healthy">Restore Healthy Baseline</option>
            </select>
            <button class="btn primary" onclick="applySelectedScenario()">Inject Scenario</button>
          </div>
          <div class="kpi-sub" id="sim-status-line" style="white-space:normal">Checking simulator service status...</div>
        </div>
        <div id="fleet-cards" class="card-grid"></div>
        <div id="fleet-detail" class="card" style="margin-bottom:14px"></div>
        <div class="card">
          <div class="card-h">
            <h2 class="card-title">Live Event Stream Monitor</h2>
            <div class="row-actions">
              <select id="ev-filter-vid"><option value="">All Vehicles</option></select>
              <select id="ev-filter-type"><option value="all">All Event Types</option><option value="valid">Valid</option><option value="invalid">Invalid</option><option value="duplicate">Duplicate</option></select>
            </div>
          </div>
          <div style="overflow-x:auto">
            <table>
              <thead><tr><th>Timestamp</th><th>Vehicle</th><th>Event Type</th><th>SOC</th><th>Temperature</th><th>Status</th></tr></thead>
              <tbody id="event-stream-body"></tbody>
            </table>
          </div>
        </div>
      </section>

      <!-- 3. BATTERY INTELLIGENCE -->
      <section id="page-battery" class="page">
        <div class="two-col" id="battery-top"></div>
        <div class="two-col">
          <div class="card"><div class="card-h"><h2 class="card-title">Battery Temperature History</h2></div><div id="bat-chart-temp" class="chart-box"></div></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Pack Voltage History</h2></div><div id="bat-chart-volt" class="chart-box"></div></div>
        </div>
        <div class="two-col">
          <div class="card" id="battery-cells"></div>
          <div class="card" id="battery-rul"></div>
        </div>
      </section>

      <!-- 4. CHARGING INTELLIGENCE -->
      <section id="page-charging" class="page">
        <div class="two-col">
          <div class="card" id="charging-controls-card"></div>
          <div class="card" id="charging-rec-card"></div>
        </div>
        <div class="two-col">
          <div class="card" id="charging-sessions-card"></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Energy Consumption Trend (kWh/100km)</h2></div><div id="chg-chart-energy" class="chart-box"></div></div>
        </div>
      </section>

      <!-- 5. PREDICTIVE MAINTENANCE -->
      <section id="page-maintenance" class="page">
        <div class="two-col">
          <div class="card" id="maint-risk-card"></div>
          <div class="card" id="maint-faults-card"></div>
        </div>
        <div class="two-col">
          <div class="card" id="maint-alerts-card"></div>
          <div class="card" id="maint-history-card"></div>
        </div>
      </section>

      <!-- 6. ANALYTICS -->
      <section id="page-analytics" class="page">
        <div class="kpi-grid" id="analytics-kpis"></div>
        <div class="two-col">
          <div class="card"><div class="card-h"><h2 class="card-title">SOC Over Time (%)</h2></div><div id="ana-soc" class="chart-box"></div></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Battery Current Over Time (A)</h2></div><div id="ana-curr" class="chart-box"></div></div>
        </div>
        <div class="two-col">
          <div class="card"><div class="card-h"><h2 class="card-title">Pack Voltage Over Time (V)</h2></div><div id="ana-volt" class="chart-box"></div></div>
          <div class="card"><div class="card-h"><h2 class="card-title">Energy Consumption Over Time</h2></div><div id="ana-eng" class="chart-box"></div></div>
        </div>
      </section>

      <!-- 7. AI ASSISTANT -->
      <section id="page-assistant" class="page">
        <div class="two-col">
          <div class="card">
            <div class="card-h"><h2 class="card-title">EVision AI Decision Intelligence Assistant</h2><span id="ai-mode" class="pill cyan">Rule + Provenance</span></div>
            <div class="row-actions" style="margin-bottom:10px" id="ai-suggestions"></div>
            <div id="chat-log" class="chat-log"></div>
            <div id="ai-thinking" class="thought-line" style="display:none"><div class="thought-dots"><span></span><span></span><span></span></div><span>Inspecting live Condense telemetry &amp; fault provenance...</span></div>
            <div class="row-actions">
              <input id="ai-input" style="flex:1" placeholder="Ask about fleet health, overheating, charging schedule, risk..." />
              <button class="btn primary" id="ai-send">Ask Assistant</button>
            </div>
          </div>
          <div class="card">
            <div class="card-h">
              <h2 class="card-title">Explainable Evidence &amp; Provenance</h2>
              <button class="btn" onclick="copyProvenance()">Copy JSON</button>
            </div>
            <pre id="ai-provenance">Ask a question to inspect Measured Telemetry vs Calculated Metrics vs Simulated ML vs Rule-Based Recommendations.</pre>
          </div>
        </div>
      </section>

      <!-- 8. SETTINGS & DEMO -->
      <section id="page-settings" class="page">
        <div class="two-col">
          <div class="card" id="demo-card"></div>
          <div class="card" id="settings-card"></div>
        </div>
        <div class="card" id="security-card"></div>
      </section>
    </main>
  </div>
</div>

<div id="toast-stack" class="toast-stack" aria-live="polite"></div>

<script>
const state = {
  snap: null, page: 'overview', vehicle: 'ALL', windowMin: 15, search: '', demoStep: 0,
  fxEnabled: true, prevNums: {}, lastAlertCount: 0, seenEvents: new Set(), chartSeries: {}, lastTotalEvents: 0,
  sseState: 'init', sseDelayMs: 1000, es: null, fetchError: null
};
const SUGGESTED = [
  'Which vehicle has the lowest battery health?',
  'Which vehicle needs maintenance first?',
  'Why is this battery overheating?',
  'Which vehicle should charge first?',
  'What is the estimated charging cost?',
  'Which vehicle has the highest risk?',
  'How much battery degradation is estimated?',
  'What is the best charging recommendation?'
];
const DEMO_STEPS = [
  { page: 'fleet', title: '1. Start 5-Vehicle Simulator', action: { cmd: 'start' } },
  { page: 'overview', title: '2. Confirm 5 Vehicles Streaming', action: null },
  { page: 'battery', title: '3. Inspect Battery Intelligence', focusVehicle: 'EV_004' },
  { page: 'fleet', title: '4. Trigger EV_002 Overheating Anomaly', action: { cmd: 'trigger_scenario', scenario: 'overheating', vehicle_id: 'EV_002' }, focusVehicle: 'EV_002' },
  { page: 'maintenance', title: '5. Verify Thermal Alert Generated', focusVehicle: 'EV_002' },
  { page: 'charging', title: '6. Open Smart Charging Intelligence', focusVehicle: 'EV_003' },
  { page: 'charging', title: '7. Compare Off-Peak Tariff Cost Optimization', focusVehicle: 'EV_005' },
  { page: 'maintenance', title: '8. Review Predictive Maintenance Priority Queue', focusVehicle: 'EV_004' },
  { page: 'assistant', title: '9. Ask AI Assistant About EV_002 Overheating', ask: 'Why is EV_002 overheating?' },
  { page: 'analytics', title: '10. Verify End-to-End Telemetry Provenance', action: null }
];

const q = (id) => document.getElementById(id);
const esc = (v) => String(v ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const postJson = async (url, payload) => {
  const res = await fetch(url, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(payload) });
  let data = {};
  try { data = await res.json(); } catch {}
  return { httpStatus: res.status, httpOk: res.ok, ...data };
};

const showToast = (title, detail = '', tone = 'cyan') => {
  const stack = q('toast-stack');
  if (!stack) return;
  const el = document.createElement('div');
  el.className = `toast ${tone}`;
  el.innerHTML = `<div class="toast-title">${esc(title)}</div>${detail ? `<div class="toast-sub">${esc(detail)}</div>` : ''}`;
  stack.appendChild(el);
  while (stack.children.length > 4) stack.removeChild(stack.firstChild);
  setTimeout(() => { el.style.opacity = '0'; el.style.transform = 'translateX(20px)'; setTimeout(() => el.remove(), 220); }, 3200);
};

let bgRipples = [];
const triggerBgPulse = (color = '#00d4ff', xFrac = 0.5, yFrac = 0.35) => {
  if (!state.fxEnabled) return;
  bgRipples.push({ xFrac, yFrac, r: 10, maxR: 520, alpha: 0.45, color });
  if (bgRipples.length > 6) bgRipples.shift();
};

const initAmbientCanvas = () => {
  const canvas = q('bg-canvas');
  if (!canvas || !canvas.getContext) return;
  const ctx = canvas.getContext('2d');
  let w = 0, h = 0, mx = -9999, my = -9999;
  const resize = () => {
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    w = window.innerWidth; h = window.innerHeight;
    canvas.width = w * dpr; canvas.height = h * dpr;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  };
  window.addEventListener('resize', resize);
  document.addEventListener('pointermove', (e) => { mx = e.clientX; my = e.clientY; }, { passive: true });
  resize();

  const step = () => {
    if (!document.hidden && state.fxEnabled && !window.matchMedia('(prefers-reduced-motion: reduce)').matches) {
      ctx.clearRect(0, 0, w, h);
      const gap = 34;
      for (let x = 16; x < w; x += gap) {
        for (let y = 16; y < h; y += gap) {
          const dx = x - mx, dy = y - my;
          const dist = Math.hypot(dx, dy);
          let alpha = 0.14, rad = 1.15;
          if (dist < 160) {
            const k = 1 - dist / 160;
            alpha += k * 0.45;
            rad += k * 1.4;
          }
          for (const rp of bgRipples) {
            const rx = rp.xFrac * w, ry = rp.yFrac * h;
            const dR = Math.abs(Math.hypot(x - rx, y - ry) - rp.r);
            if (dR < 38) alpha = Math.max(alpha, (1 - dR / 38) * rp.alpha * 0.85);
          }
          ctx.fillStyle = `rgba(0, 212, 255, ${alpha.toFixed(3)})`;
          ctx.beginPath();
          ctx.arc(x, y, rad, 0, Math.PI * 2);
          ctx.fill();
        }
      }
      for (let i = bgRipples.length - 1; i >= 0; i--) {
        const rp = bgRipples[i];
        rp.r += 7.5;
        rp.alpha *= 0.965;
        if (rp.r > rp.maxR || rp.alpha < 0.02) bgRipples.splice(i, 1);
      }
    }
    requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
};

const initInteractiveSurfaces = () => {
  document.addEventListener('pointermove', (e) => {
    if (!state.fxEnabled) return;
    const card = e.target.closest?.('.card');
    if (!card) return;
    const rect = card.getBoundingClientRect();
    const x = e.clientX - rect.left, y = e.clientY - rect.top;
    card.style.setProperty('--mx', `${x.toFixed(1)}px`);
    card.style.setProperty('--my', `${y.toFixed(1)}px`);
    if (card.classList.contains('tilt-card')) {
      const rx = ((0.5 - y / Math.max(1, rect.height)) * 6).toFixed(2);
      const ry = ((x / Math.max(1, rect.width) - 0.5) * 6).toFixed(2);
      card.style.setProperty('--rx', `${rx}deg`);
      card.style.setProperty('--ry', `${ry}deg`);
    }
  }, { passive: true });

  document.addEventListener('pointerout', (e) => {
    const card = e.target.closest?.('.tilt-card');
    if (card && !card.contains(e.relatedTarget)) {
      card.style.setProperty('--rx', '0deg');
      card.style.setProperty('--ry', '0deg');
    }
  });

  document.addEventListener('click', (e) => {
    const btn = e.target.closest?.('.btn, .nav-btn');
    if (!btn || btn.disabled) return;
    const rect = btn.getBoundingClientRect();
    const r = document.createElement('span');
    r.className = 'ripple';
    const size = Math.max(rect.width, rect.height);
    r.style.width = r.style.height = `${size}px`;
    r.style.left = `${(e.clientX || rect.left + rect.width / 2) - rect.left - size / 2}px`;
    r.style.top = `${(e.clientY || rect.top + rect.height / 2) - rect.top - size / 2}px`;
    btn.appendChild(r);
    setTimeout(() => r.remove(), 540);
  });
};

const switchPage = (name) => {
  state.page = name;
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.toggle('active', b.dataset.page === name));
  document.querySelectorAll('.page').forEach(p => {
    const isTarget = p.id === `page-${name}`;
    p.classList.toggle('active', isTarget);
    p.classList.remove('page-enter');
    if (isTarget) {
      void p.offsetWidth;
      p.classList.add('page-enter');
    }
  });
  triggerBgPulse('#00d4ff', 0.45, 0.25);
  renderAll();
};

const renderKpiGrid = (containerId, items) => {
  const el = q(containerId);
  if (!el) return;
  el.innerHTML = items.map(([l, v, sub]) => {
    const key = `${containerId}:${l}`;
    const num = typeof v === 'number' ? v : (String(v).endsWith('%') ? parseFloat(v) : NaN);
    const prev = state.prevNums[key];
    const changed = Number.isFinite(num) && prev !== undefined && Math.abs(num - prev) > 0.001;
    if (Number.isFinite(num)) state.prevNums[key] = num;
    return `<div class="card"><div class="kpi-lbl">${esc(l)}</div><div class="kpi-val ${changed ? 'num-bump' : ''}" data-kpi="${esc(key)}">${esc(v)}</div>${sub ? `<div class="kpi-sub">${esc(sub)}</div>` : ''}</div>`;
  }).join('');
};

const drawBatteryTwin3D = (bundle) => {
  if (!bundle) {
    return `<svg viewBox="0 0 320 155" style="width:100%;max-width:340px;height:145px">
      <polygon points="160,22 280,68 160,114 40,68" fill="rgba(0,212,255,0.06)" stroke="rgba(0,212,255,0.35)" stroke-dasharray="4 4"/>
      <text x="160" y="72" text-anchor="middle" fill="#94A3B8" font-size="11">Waiting for telemetry pack...</text>
    </svg>`;
  }
  const st = bundle.source_telemetry, bh = bundle.battery_health;
  const soc = Math.max(0, Math.min(100, Number(st.soc) || 0));
  const temp = Number(st.temperature) || 25;
  const accent = temp >= 58 ? '#EF4444' : (temp >= 45 ? '#F59E0B' : (st.charging_status ? '#00D4FF' : '#10B981'));
  const banks = 8;
  const filled = Math.round((soc / 100) * banks);
  let cellsSvg = '';
  for (let i = 0; i < banks; i++) {
    const x0 = 88 + i * 18;
    const isOn = i < filled;
    cellsSvg += `<rect x="${x0}" y="54" width="13" height="36" rx="3" fill="${isOn ? accent : 'rgba(34,48,68,0.65)'}" opacity="${isOn ? '0.92' : '0.45'}" stroke="${accent}" stroke-opacity="0.35"/>`;
  }
  const flowBadge = st.charging_status
    ? `<text x="160" y="138" text-anchor="middle" fill="#00D4FF" font-size="10.5" font-family="ui-monospace,monospace">&gt;&gt;&gt; CHARGING ACTIVE (${st.charging_power} kW) &gt;&gt;&gt;</text>`
    : `<text x="160" y="138" text-anchor="middle" fill="#94A3B8" font-size="10.5" font-family="ui-monospace,monospace">${esc(bundle.vehicle_id)} PACK TWIN &bull; ${esc(bh.condition_class.toUpperCase())}</text>`;
  return `<svg viewBox="0 0 320 150" style="width:100%;max-width:340px;height:142px">
    <defs>
      <radialGradient id="twinGlow" cx="50%" cy="50%" r="50%">
        <stop offset="0%" stop-color="${accent}" stop-opacity="0.28"/>
        <stop offset="100%" stop-color="${accent}" stop-opacity="0"/>
      </radialGradient>
    </defs>
    <ellipse cx="160" cy="78" rx="130" ry="52" fill="url(#twinGlow)"/>
    <polygon points="160,16 292,66 160,116 28,66" fill="rgba(12,19,30,0.85)" stroke="${accent}" stroke-width="1.4" stroke-opacity="0.72"/>
    <polygon points="28,66 160,116 160,126 28,76" fill="rgba(8,13,22,0.92)" stroke="${accent}" stroke-opacity="0.4"/>
    <polygon points="292,66 160,116 160,126 292,76" fill="rgba(16,26,40,0.92)" stroke="${accent}" stroke-opacity="0.4"/>
    <rect x="78" y="46" width="164" height="52" rx="7" fill="rgba(5,8,13,0.85)" stroke="${accent}" stroke-opacity="0.45"/>
    ${cellsSvg}
    <text x="160" y="37" text-anchor="middle" fill="#F8FAFC" font-size="11" font-weight="700">${esc(bundle.vehicle_id)} &bull; SOC ${soc.toFixed(1)}% &bull; ${temp.toFixed(1)}&deg;C</text>
    ${flowBadge}
  </svg>`;
};

const drawSvgChart = (el, seriesList, yUnit = '') => {
  if (!el) return;
  const flat = seriesList.flatMap(s => s.pts.map(p => p.y));
  if (!flat.length) {
    el.innerHTML = '<div class="empty-box" style="padding:54px">Waiting for live streamed points in selected window...</div>';
    return;
  }
  const id = el.id || 'chart';
  state.chartSeries[id] = { seriesList, yUnit };
  const w = 540, h = 185, padL = 44, padR = 14, padT = 14, padB = 24;
  let minY = Math.min(...flat), maxY = Math.max(...flat);
  if (Math.abs(maxY - minY) < 0.01) { minY -= 1; maxY += 1; }
  const colors = ['#00D4FF', '#F59E0B', '#10B981', '#EF4444', '#A855F7'];

  const gridLines = [0.25, 0.5, 0.75].map(frac => {
    const gy = padT + frac * (h - padT - padB);
    return `<line x1="${padL}" y1="${gy.toFixed(1)}" x2="${w - padR}" y2="${gy.toFixed(1)}" stroke="rgba(56,86,120,0.22)" stroke-dasharray="3 3"/>`;
  }).join('');

  const defs = seriesList.map((s, idx) => {
    const col = colors[idx % colors.length];
    return `<linearGradient id="cg-${id}-${idx}" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="${col}" stop-opacity="0.24"/><stop offset="100%" stop-color="${col}" stop-opacity="0"/></linearGradient>`;
  }).join('');

  const paths = seriesList.map((s, idx) => {
    if (!s.pts.length) return '';
    const col = colors[idx % colors.length];
    const ptsXY = s.pts.map((p, i) => {
      const x = padL + (i / Math.max(1, s.pts.length - 1)) * (w - padL - padR);
      const y = padT + (1 - (p.y - minY) / (maxY - minY)) * (h - padT - padB);
      return [x, y];
    });
    const coords = ptsXY.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(' ');
    const area = seriesList.length === 1 && ptsXY.length > 1
      ? `<polygon points="${ptsXY[0][0].toFixed(1)},${h - padB} ${coords} ${ptsXY[ptsXY.length - 1][0].toFixed(1)},${h - padB}" fill="url(#cg-${id}-${idx})"/>`
      : '';
    const last = ptsXY[ptsXY.length - 1];
    return `${area}<polyline fill="none" stroke="${col}" stroke-width="2.1" stroke-linejoin="round" points="${coords}" />
      <circle cx="${last[0].toFixed(1)}" cy="${last[1].toFixed(1)}" r="3.4" fill="${col}" stroke="#05080D" stroke-width="1.2"/>`;
  }).join('');

  const legend = seriesList.map((s, idx) => `<span style="color:${colors[idx % colors.length]};margin-right:10px;font-size:11px">&#9632; ${esc(s.name)}</span>`).join('');
  el.innerHTML = `<div style="padding:0 6px 2px">${legend}</div>
    <svg class="chart-svg" data-chart-id="${esc(id)}" viewBox="0 0 ${w} ${h}" style="width:100%;height:158px;display:block;cursor:crosshair">
      <defs>${defs}</defs>
      ${gridLines}
      <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${h - padB}" stroke="#223044"/>
      <line x1="${padL}" y1="${h - padB}" x2="${w - padR}" y2="${h - padB}" stroke="#223044"/>
      <text x="4" y="${padT + 8}" fill="#94A3B8" font-size="10">${maxY.toFixed(1)}${yUnit}</text>
      <text x="4" y="${h - padB}" fill="#94A3B8" font-size="10">${minY.toFixed(1)}${yUnit}</text>
      ${paths}
    </svg><div class="chart-tooltip"></div>`;

  const svg = el.querySelector('.chart-svg');
  const tip = el.querySelector('.chart-tooltip');
  if (svg && tip) {
    svg.addEventListener('mousemove', (ev) => {
      const rect = svg.getBoundingClientRect();
      const relX = (ev.clientX - rect.left) / Math.max(1, rect.width);
      const frac = Math.max(0, Math.min(1, (relX * w - padL) / (w - padL - padR)));
      const lines = seriesList.filter(s => s.pts.length).map((s, idx) => {
        const i = Math.min(s.pts.length - 1, Math.round(frac * (s.pts.length - 1)));
        const col = colors[idx % colors.length];
        return `<span style="color:${col}">&#9632;</span> ${esc(s.name)}: <strong>${Number(s.pts[i].y).toFixed(2)}${yUnit}</strong>`;
      });
      if (!lines.length) return;
      tip.innerHTML = lines.join('<br/>');
      tip.style.display = 'block';
      tip.style.left = `${Math.min(el.clientWidth - 150, Math.max(8, ev.clientX - el.getBoundingClientRect().left + 12))}px`;
      tip.style.top = '18px';
    });
    svg.addEventListener('mouseleave', () => { tip.style.display = 'none'; });
  }
};

const drawGauge = (label, val, unit, color) => {
  const pct = Math.max(0, Math.min(100, Number(val) || 0));
  const arcLen = 172.8;
  const dash = (pct / 100) * arcLen;
  return `<div style="text-align:center"><svg viewBox="0 0 140 92" style="width:142px;height:92px">
    <path d="M 15 75 A 55 55 0 0 1 125 75" fill="none" stroke="rgba(56,86,120,0.38)" stroke-width="11" stroke-linecap="round"/>
    <path d="M 15 75 A 55 55 0 0 1 125 75" fill="none" stroke="${color}" stroke-width="11" stroke-linecap="round" stroke-dasharray="${dash.toFixed(1)} 200" style="transition:stroke-dasharray .45s cubic-bezier(0.22,1,0.36,1)"/>
    <text x="70" y="61" text-anchor="middle" fill="#F8FAFC" font-size="18" font-weight="800">${pct.toFixed(1)}${unit}</text>
    <text x="70" y="82" text-anchor="middle" fill="#94A3B8" font-size="10.5" letter-spacing="0.06em">${esc(label)}</text>
  </svg></div>`;
};

const matchesSearch = (obj) => {
  if (!state.search) return true;
  return JSON.stringify(obj).toLowerCase().includes(state.search.toLowerCase());
};

const filteredVehicleIds = (snap) => {
  const all = Object.keys((snap.intelligence && snap.intelligence.vehicles) || {}).sort();
  if (!state.search) return all;
  return all.filter(id => matchesSearch(snap.intelligence.vehicles[id]));
};

const activeVehicleBundle = (snap) => {
  const vehicles = (snap.intelligence && snap.intelligence.vehicles) || {};
  const ids = Object.keys(vehicles).sort();
  if (!ids.length) return null;
  if (state.vehicle !== 'ALL' && vehicles[state.vehicle]) return vehicles[state.vehicle];
  return vehicles[ids[0]];
};

const renderOverview = (snap) => {
  const intel = snap.intelligence || { summary: {}, vehicles: {}, active_alerts: [] };
  const s = intel.summary || {};
  const focus = activeVehicleBundle(snap);
  const simSt = snap.simulator_status || {};
  const simConn = snap.simulator_connection || {};
  const simBadge = !simConn.connected ? 'LINK PENDING' : (simSt.running ? (simSt.paused ? 'PAUSED' : 'ACTIVE') : 'STOPPED');

  q('ov-hero').innerHTML = `
    <div>
      <div style="display:flex;align-items:center;gap:8px;margin-bottom:6px">
        <span class="pill ok"><span class="status-dot"></span>CONDENSE REAL-TIME PIPELINE</span>
        <span class="pill cyan">5-VEHICLE FLEET INTELLIGENCE</span>
      </div>
      <div style="font-size:20px;font-weight:800;letter-spacing:-0.02em" class="shiny-text">Mission Control &amp; Battery Telemetry Command</div>
      <div style="font-size:12.5px;color:var(--muted);margin-top:4px">Streaming synthetic BMS telemetry over Condense Kafka with real-time validation, tapered charging optimization, and transparent anomaly triage.</div>
      <div class="pipeline-track">
        <span class="pipe-node">1. Simulator (${esc(simBadge)})</span><span class="pipe-arrow">&#9656;</span>
        <span class="pipe-node">2. Condense Kafka (${snap.valid_events ?? 0} valid)</span><span class="pipe-arrow">&#9656;</span>
        <span class="pipe-node">3. Validator (${snap.invalid_events ?? 0} DLQ)</span><span class="pipe-arrow">&#9656;</span>
        <span class="pipe-node">4. Risk &amp; AI Engine</span>
      </div>
      <div class="row-actions" style="margin-top:11px">
        <button class="btn primary" onclick="jumpToPage('settings')">Launch Guided Demo (10 Steps)</button>
        <button class="btn emerald" onclick="simCmd({cmd:'start'})">Start Stream</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'overheating',vehicle_id:'EV_002'})">Test Thermal Fault</button>
      </div>
    </div>
    <div style="display:flex;flex-direction:column;align-items:center;justify-content:center">${drawBatteryTwin3D(focus)}</div>`;

  const kpis = [
    ['Total Vehicles', s.total_vehicles ?? 0, 'Observed in fleet'],
    ['Active Vehicles', s.active_vehicles ?? 0, (snap.active_vehicles || []).join(', ') || 'Waiting'],
    ['Average SOC', `${s.average_soc ?? 0}%`, 'Measured pack SOC'],
    ['Average SOH', `${s.average_soh ?? 0}%`, 'Estimated SOH index'],
    ['Active Charging', s.active_charging_sessions ?? 0, 'Concurrent sessions'],
    ['Critical Alerts', s.critical_alerts_count ?? 0, 'Open safety faults'],
    ['Fleet Health Score', s.fleet_health_score ?? 0, 'SOH & risk adjusted'],
    ['Live Events', snap.total_received_events ?? 0, `V:${snap.valid_events||0} I:${snap.invalid_events||0} D:${snap.duplicate_events||0}`],
  ];
  renderKpiGrid('overview-kpis', kpis);
  q('ov-win').textContent = `${state.windowMin}m window`;

  const ids = filteredVehicleIds(snap);
  const hist = (intel.histories || {});
  const targetIds = state.vehicle === 'ALL' ? ids : ids.filter(x => x === state.vehicle);
  drawSvgChart(q('ov-chart-soc'), targetIds.map(id => ({ name: id, pts: (hist[id]||[]).map(p => ({ y: p.soc })) })), '%');

  const classes = { Excellent: 0, Good: 0, Fair: 0, Degraded: 0, Critical: 0 };
  Object.values(intel.vehicles || {}).forEach(v => { const c = v.battery_health?.condition_class || 'Fair'; classes[c] = (classes[c]||0) + 1; });
  q('ov-dist').innerHTML = Object.entries(classes).map(([k, n]) => `
    <div style="margin-bottom:7px"><div class="kv"><span class="k">${k}</span><span class="v">${n}</span></div>
    <div class="bar-track"><div class="bar-fill" style="width:${Object.keys(intel.vehicles||{}).length ? (n/Object.keys(intel.vehicles||{}).length)*100 : 0}%"></div></div></div>`).join('');

  const alerts = (intel.active_alerts || []).filter(matchesSearch).slice(0, 4);
  q('ov-alerts').innerHTML = alerts.length ? alerts.map(a => `<div class="kv" style="padding:5px 0;border-bottom:1px solid var(--border)"><span class="k"><strong style="color:${a.severity==='CRITICAL'?'var(--red)':'var(--amber)'}">${esc(a.severity)}</strong> ${esc(a.title)}</span><span class="v">x${a.occurrence_count}</span></div>`).join('') : '<div class="kpi-sub">No matching active alerts.</div>';

  q('ov-table').innerHTML = ids.length ? ids.map(id => {
    const v = intel.vehicles[id], st = v.source_telemetry, drv = v.derived, bh = v.battery_health;
    return `<tr><td><strong>${esc(id)}</strong></td><td>${esc(v.scenario || '—')}</td><td>${st.soc}%</td><td>${st.soh}% (${esc(bh.condition_class)})</td><td>${st.temperature}&deg;C</td><td>${st.voltage}V / ${st.current}A</td><td>${drv.estimated_remaining_range_km} km</td><td>${v.risk.total_risk_score}/100</td><td><button class="btn" onclick="selectVehicle('${esc(id)}','battery')">Inspect</button></td></tr>`;
  }).join('') : '<tr><td colspan="9" class="k">Waiting for Condense stream events (or clear search filter)...</td></tr>';
};

const renderFleet = (snap) => {
  const sim = snap.simulator_status;
  const conn = snap.simulator_connection || {};
  const pausedList = sim?.paused_vehicles || [];
  if (conn.connected && sim) {
    const stateLabel = sim.running ? (sim.paused ? 'PAUSED' : 'RUNNING') : 'STOPPED';
    q('sim-status-line').textContent = `${conn.status_text} (${conn.mode}, ${conn.latency_ms ?? 0} ms) | State: ${stateLabel} | Interval: ${sim.interval_ms ?? '—'} ms | Tick: ${sim.tick_count ?? 0} | Paused vehicles: ${pausedList.join(', ') || 'None'} | Last event: ${snap.last_event_timestamp || '—'}`;
  } else {
    q('sim-status-line').textContent = `${conn.status_text || 'SIMULATOR DISCONNECTED'} — ${conn.last_error || 'Control API not connected.'} (Kafka stream continues independently if simulator pod is running).`;
  }

  const intel = snap.intelligence || { vehicles: {} };
  const ids = filteredVehicleIds(snap);
  q('fleet-cards').innerHTML = ids.length ? ids.map(id => {
    const v = intel.vehicles[id], st = v.source_telemetry, drv = v.derived;
    const isPaused = pausedList.includes(id);
    const cls = state.vehicle === id ? 'card tilt-card selected' : 'card tilt-card';
    return `<div class="${cls}" style="cursor:pointer" onclick="selectVehicle('${esc(id)}','fleet')">
      <div class="card-h"><strong style="color:var(--cyan)">${esc(id)}</strong><span class="pill ${isPaused?'warn':(st.temperature>=50?'warn':(st.charging_status?'cyan':'ok'))}"><span class="status-dot"></span>${isPaused?'PAUSED':(st.charging_status?'CHARGING':'ACTIVE')}</span></div>
      <div style="margin-bottom:8px"><div class="bar-track"><div class="bar-fill" style="width:${Math.max(0,Math.min(100,st.soc))}%"></div></div></div>
      <div class="kv">
        <span class="k">SOC / SOH</span><span class="v">${st.soc}% / ${st.soh}%</span>
        <span class="k">Temperature</span><span class="v">${st.temperature} &deg;C</span>
        <span class="k">Voltage / Current</span><span class="v">${st.voltage} V / ${st.current} A</span>
        <span class="k">Est. Range</span><span class="v">${drv.estimated_remaining_range_km} km</span>
        <span class="k">Last Update</span><span class="v" style="font-size:11px">${esc(st.timestamp)}</span>
      </div></div>`;
  }).join('') : '<div class="empty-box">Waiting for live streamed EV telemetry...</div>';

  const cur = activeVehicleBundle(snap);
  if (cur) {
    const st = cur.source_telemetry, d = cur.derived;
    const isPaused = pausedList.includes(cur.vehicle_id);
    const toggleBtn = isPaused
      ? `<button class="btn emerald" onclick="simCmd({cmd:'resume_vehicle',vehicle_id:'${esc(cur.vehicle_id)}'})">Resume ${esc(cur.vehicle_id)}</button>`
      : `<button class="btn amber" onclick="simCmd({cmd:'pause_vehicle',vehicle_id:'${esc(cur.vehicle_id)}'})">Pause ${esc(cur.vehicle_id)}</button>`;
    q('fleet-detail').innerHTML = `<div class="card-h"><h2 class="card-title">Vehicle Detail: ${esc(cur.vehicle_id)} (${esc(cur.scenario)})</h2>
      <div class="row-actions">${toggleBtn}<button class="btn" onclick="simCmd({cmd:'reset_vehicle',vehicle_id:'${esc(cur.vehicle_id)}'})">Reset ${esc(cur.vehicle_id)}</button></div></div>
      <div class="two-col" style="margin-bottom:0">
        <div><h4 style="margin:0 0 8px;color:var(--cyan)">Measured Source Telemetry (Synthetic=${cur.synthetic})</h4>
          <div class="kv"><span class="k">Event ID</span><span class="v">${esc(st.event_id)}</span><span class="k">Speed</span><span class="v">${st.speed} km/h</span><span class="k">Charging Power</span><span class="v">${st.charging_power} kW</span><span class="k">Coordinates</span><span class="v">${st.latitude}, ${st.longitude}</span></div></div>
        <div><h4 style="margin:0 0 8px;color:var(--emerald)">Derived Real-Time Metrics (Calculated)</h4>
          <div class="kv"><span class="k">Battery Power</span><span class="v">${d.battery_power_kw} kW</span><span class="k">SOC Rate</span><span class="v">${d.soc_change_rate_pct_per_min ?? 'warming'} %/min</span><span class="k">Temp Trend</span><span class="v">${esc(d.temperature_direction)}</span><span class="k">Quality</span><span class="v">${esc(d.data_quality_status)}</span></div></div>
      </div>`;
  } else { q('fleet-detail').innerHTML = '<div class="empty-box">Select a vehicle once telemetry arrives.</div>'; }

  const vidF = q('ev-filter-vid').value, typeF = q('ev-filter-type').value;
  const merged = [
    ...(snap.recent_valid || []).map(e => ({ id: e.event_id, ts: e.timestamp, vid: e.vehicle_id, type: 'valid', soc: e.soc, temp: e.temperature, status: e.validation_status })),
    ...(snap.recent_invalid || []).map(e => ({ id: e.event_id || e.validated_at, ts: e.timestamp || e.validated_at, vid: e.vehicle_id || 'unknown', type: e.validation_status === 'duplicate' ? 'duplicate' : 'invalid', soc: e.raw_payload?.soc ?? '—', temp: e.raw_payload?.temperature ?? '—', status: e.validation_status || 'invalid' })),
  ].filter(r => (!vidF || r.vid === vidF) && (typeF === 'all' || r.type === typeF) && matchesSearch(r)).slice(0, 25);
  q('event-stream-body').innerHTML = merged.map(r => {
    const key = `${r.type}:${r.id}:${r.ts}`;
    const isNew = !state.seenEvents.has(key);
    if (isNew) {
      state.seenEvents.add(key);
      if (state.seenEvents.size > 400) state.seenEvents.clear();
    }
    return `<tr class="${isNew ? 'row-flash' : ''}"><td style="font-size:11px">${esc(r.ts)}</td><td>${esc(r.vid)}</td><td>${esc(r.type)}</td><td>${esc(r.soc)}</td><td>${esc(r.temp)}</td><td><span class="pill ${r.type==='valid'?'ok':(r.type==='duplicate'?'warn':'bad')}">${esc(r.status)}</span></td></tr>`;
  }).join('') || '<tr><td colspan="6" class="k">No matching stream events.</td></tr>';
};

const renderBattery = (snap) => {
  const cur = activeVehicleBundle(snap);
  if (!cur) { q('battery-top').innerHTML = '<div class="empty-box">Waiting for live battery telemetry...</div>'; return; }
  const st = cur.source_telemetry, bh = cur.battery_health, drv = cur.derived, hs = snap.intelligence.histories?.[cur.vehicle_id] || [];
  q('battery-top').innerHTML = `
    <div class="card">
      <div class="card-h"><h2 class="card-title">${esc(cur.vehicle_id)} Battery Gauges &amp; Pack Twin</h2><span class="pill ${bh.condition_class==='Critical'?'bad':'ok'}">${esc(bh.condition_class)} (Estimated Model)</span></div>
      <div style="display:flex;justify-content:space-around;flex-wrap:wrap;gap:12px">${drawGauge('SOC', st.soc, '%', '#00D4FF')}${drawGauge('SOH', st.soh, '%', '#10B981')}${drawGauge('RISK', cur.risk.total_risk_score, '', '#F59E0B')}</div>
      <div style="display:flex;justify-content:center;margin-top:6px">${drawBatteryTwin3D(cur)}</div>
      <div class="kpi-sub" style="white-space:normal;margin-top:6px">${esc(bh.model_note)}</div>
    </div>
    <div class="card">
      <div class="card-h"><h2 class="card-title">Capacity, Range &amp; Degradation Factors</h2><span class="pill cyan">Rule + Model Estimate</span></div>
      <div class="kv">
        <span class="k">Est. Remaining Range</span><span class="v">${drv.estimated_remaining_range_km} km</span>
        <span class="k">Usable / Rated Capacity</span><span class="v">${bh.estimated_usable_capacity_kwh} / ${bh.rated_capacity_kwh} kWh</span>
        <span class="k">SOH Uncertainty Band</span><span class="v">&plusmn;${bh.soh_uncertainty_pct}%</span>
        <span class="k">Cycle Count</span><span class="v">${bh.cycle_count}</span>
        <span class="k">Est. Degradation Rate</span><span class="v">${bh.degradation_rate_pct_per_100_cycles}% / 100 cyc</span>
        <span class="k">Thermal Stress Level</span><span class="v">${esc(bh.thermal_stress_level)}</span>
        <span class="k">Charging Behavior</span><span class="v">${st.charging_status ? `Charging (${st.charging_power} kW)` : 'Discharging / Driving'}</span>
      </div>
    </div>`;
  drawSvgChart(q('bat-chart-temp'), [{ name: `${cur.vehicle_id} Temp`, pts: hs.map(p => ({ y: p.temperature })) }], 'C');
  drawSvgChart(q('bat-chart-volt'), [{ name: `${cur.vehicle_id} Voltage`, pts: hs.map(p => ({ y: p.voltage })) }], 'V');

  const cells = cur.cell_monitoring;
  if (cells.available) {
    q('battery-cells').innerHTML = `<div class="card-h"><h2 class="card-title">Synthetic Cell Voltage Monitor</h2><span class="pill ${cells.imbalance_status==='balanced'?'ok':'warn'}">Spread: ${cells.spread_mv} mV</span></div>
      <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:8px">${cells.cell_voltages.map((cv, i) => `<div class="card" style="padding:8px;text-align:center"><div class="k" style="font-size:11px">Cell ${i+1}</div><div style="font-weight:700;color:${cells.abnormal_cell_indices.includes(i)?'var(--red)':'var(--cyan)'}">${cv}V</div></div>`).join('')}</div>`;
  } else {
    q('battery-cells').innerHTML = `<div class="card-h"><h2 class="card-title">Cell Voltage Monitor</h2><span class="pill warn">UNAVAILABLE</span></div><div class="kpi-sub" style="white-space:normal">${esc(cells.note)}</div>`;
  }
  const rul = bh.rul;
  q('battery-rul').innerHTML = `<div class="card-h"><h2 class="card-title">Remaining Useful Life (Simulated Estimate)</h2><span class="pill cyan">Conf: ${esc(rul.confidence)}</span></div>
    <div class="kv"><span class="k">Target SOH Threshold</span><span class="v">${rul.threshold_soh_pct}%</span><span class="k">Est. Remaining Cycles</span><span class="v">${rul.estimated_remaining_cycles}</span><span class="k">Est. Remaining Months</span><span class="v">${rul.estimated_remaining_months}</span></div>
    <ul style="margin:10px 0 0 18px;font-size:12px;color:var(--muted)">${rul.contributing_factors.map(f => `<li>${esc(f)}</li>`).join('')}</ul>`;
};

const renderCharging = (snap) => {
  const intel = snap.intelligence || {};
  const ctrl = intel.user_controls || {};
  const tariff = ctrl.tariff || {};
  const cur = activeVehicleBundle(snap);
  const ctrlCard = q('charging-controls-card');
  const editingCharging = ctrlCard && document.activeElement && ctrlCard.contains(document.activeElement) && document.activeElement.tagName === 'INPUT';
  if (!editingCharging) {
    ctrlCard.innerHTML = `<div class="card-h"><h2 class="card-title">Configurable Tariff &amp; Target Controls</h2><span class="pill cyan">Synthetic Utility</span></div>
      <div class="kv" style="gap:8px">
        <span class="k">Target SOC (%)</span><input id="c-target-soc" type="number" min="20" max="100" value="${ctrl.target_soc ?? 85}" />
        <span class="k">Max Budget (${esc(tariff.currency||'USD')})</span><input id="c-budget" type="number" min="1" max="500" step="0.5" value="${ctrl.max_budget ?? 15}" />
        <span class="k">Departure Hour (0-23 UTC)</span><input id="c-dep-hr" type="number" min="0" max="23" step="1" value="${ctrl.departure_hour ?? 7}" />
        <span class="k">Off-Peak Rate</span><input id="c-offpeak" type="number" step="0.01" value="${tariff.off_peak_rate ?? 0.11}" />
        <span class="k">Standard Rate</span><input id="c-std" type="number" step="0.01" value="${tariff.standard_rate ?? 0.18}" />
        <span class="k">Peak Rate</span><input id="c-peak" type="number" step="0.01" value="${tariff.peak_rate ?? 0.32}" />
      </div>
      <div style="margin-top:10px"><button class="btn primary" onclick="saveChargingConfig()">Apply Charging Config</button></div>`;
  }

  if (cur) {
    const rec = cur.charging_recommendation;
    q('charging-rec-card').innerHTML = `<div class="card-h"><h2 class="card-title">Smart Recommendation: ${esc(cur.vehicle_id)}</h2><span class="pill ${rec.safe_to_charge?'ok':'bad'}">${esc(rec.action)}</span></div>
      <div class="kv">
        <span class="k">Optimal Window</span><span class="v">${esc(rec.optimal_window)}</span>
        <span class="k">Power / Est. Duration</span><span class="v">${rec.recommended_power_kw} kW / ${rec.estimated_duration_min} min</span>
        <span class="k">Off-Peak / Std / Peak Cost</span><span class="v">${esc(rec.currency)} ${rec.estimated_cost_off_peak} / ${rec.estimated_cost_standard ?? '—'} / ${rec.estimated_cost_peak}</span>
        <span class="k">Potential Savings / Monthly</span><span class="v" style="color:var(--emerald)">${esc(rec.currency)} ${rec.potential_savings} / ${rec.monthly_estimate}</span>
      </div>
      <ul style="margin:8px 0 0 18px;font-size:12px;color:var(--muted)">${rec.explanations.map(e => `<li>${esc(e)}</li>`).join('')}</ul>`;
  } else {
    q('charging-rec-card').innerHTML = '<div class="empty-box">Waiting for live vehicle telemetry...</div>';
  }

  const sessions = Object.values(intel.vehicles || {}).map(v => v.charging_session);
  q('charging-sessions-card').innerHTML = `<div class="card-h"><h2 class="card-title">Concurrent Charging Sessions</h2></div>
    <table><thead><tr><th>Vehicle</th><th>Status</th><th>SOC</th><th>Power</th><th>Energy</th><th>Duration</th></tr></thead>
    <tbody>${sessions.map(s => `<tr><td>${esc(s.vehicle_id)}</td><td>${esc(s.status)}</td><td>${s.current_soc}% -> ${s.target_soc}%</td><td>${s.charging_power_kw} kW</td><td>${s.energy_delivered_kwh} kWh</td><td>${s.duration_sec}s</td></tr>`).join('') || '<tr><td colspan="6">None</td></tr>'}</tbody></table>`;
  if (cur) drawSvgChart(q('chg-chart-energy'), [{ name: `${cur.vehicle_id} Energy`, pts: (intel.histories?.[cur.vehicle_id]||[]).map(p => ({ y: p.energy_consumption })) }], '');
};

const renderMaintenance = (snap) => {
  const intel = snap.intelligence || {};
  const queue = (intel.maintenance_queue || []).filter(matchesSearch);
  q('maint-risk-card').innerHTML = `<div class="card-h"><h2 class="card-title">Fleet Heuristic Risk Ranking</h2><span class="pill warn">0-100 Index (Heuristic)</span></div>
    <table><thead><tr><th>Vehicle</th><th>Risk</th><th>Urgency</th><th>Recommended Action</th></tr></thead>
    <tbody>${queue.map(m => `<tr><td><strong>${esc(m.vehicle_id)}</strong></td><td>${m.risk_score}</td><td><span class="pill ${m.urgency==='CRITICAL'?'bad':(m.urgency==='HIGH'?'warn':'ok')}">${esc(m.urgency)}</span></td><td>${esc(m.recommended_service)}</td></tr>`).join('') || '<tr><td colspan="4">Waiting...</td></tr>'}</tbody></table>`;

  const dist = intel.fault_distribution || {};
  q('maint-faults-card').innerHTML = `<div class="card-h"><h2 class="card-title">Fault Category Distribution</h2></div>
    ${Object.entries(dist).map(([c, n]) => `<div class="kv" style="padding:5px 0;border-bottom:1px solid var(--border)"><span class="k">${esc(c)}</span><span class="v">${n}</span></div>`).join('') || '<div class="kpi-sub">Zero faults classified yet.</div>'}`;

  const alerts = (intel.active_alerts || []).filter(matchesSearch);
  q('maint-alerts-card').innerHTML = `<div class="card-h"><h2 class="card-title">Active Alerts (${alerts.length})</h2></div>
    ${alerts.map(a => `<div class="card" style="margin-bottom:8px;padding:10px"><div class="card-h"><strong>${esc(a.title)}</strong><div class="row-actions">${a.recurring_fault?'<span class="pill warn">RECURRING</span>':''}<span class="pill ${a.severity==='CRITICAL'?'bad':'warn'}">${esc(a.severity)} x${a.occurrence_count}</span></div></div>
      <div class="kpi-sub" style="white-space:normal">${esc(a.message)}</div>
      <div class="row-actions" style="margin-top:8px"><button class="btn" onclick="alertAction('${esc(a.alert_id)}','acknowledge')" ${a.acknowledged?'disabled':''}>${a.acknowledged?'Acked':'Acknowledge'}</button><button class="btn emerald" onclick="alertAction('${esc(a.alert_id)}','resolve')">Resolve</button></div></div>`).join('') || '<div class="kpi-sub">All clear — no open alerts matching filter.</div>'}`;

  const hist = (intel.alert_history || []).slice(0, 14);
  q('maint-history-card').innerHTML = `<div class="card-h"><h2 class="card-title">Resolved Alerts &amp; Maintenance Log</h2></div>
    ${hist.map(h => `<div class="kpi-sub" style="padding:4px 0;border-bottom:1px solid var(--border)">[${esc(h.resolved_at || h.created_at)}] ${esc(h.vehicle_id)}: Resolved ${esc(h.title)} (x${h.occurrence_count || 1})</div>`).join('') || '<div class="kpi-sub">No resolved alerts logged yet.</div>'}`;
};

const renderAnalytics = (snap) => {
  const simConn = snap.simulator_connection || {};
  renderKpiGrid('analytics-kpis', [
    ['Stream State', (snap.connection_status||'').toUpperCase(), 'Condense Kafka transport'],
    ['Simulator Link', simConn.connected ? (simConn.mode||'OK').toUpperCase() : 'DISCONNECTED', simConn.url || 'Status check'],
    ['Reconnect Count', snap.reconnect_count ?? 0, 'Automatic backoff recovery'],
    ['Valid Routed', snap.valid_events ?? 0, 'Processed telemetry'],
    ['Invalid / Dupes', `${snap.invalid_events ?? 0} / ${snap.duplicate_events ?? 0}`, 'DLQ invalid & deduplicated'],
  ]);
  const hist = (snap.intelligence?.histories || {});
  const ids = state.vehicle === 'ALL' ? Object.keys(hist).sort() : [state.vehicle].filter(x => hist[x]);
  drawSvgChart(q('ana-soc'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.soc })) })), '%');
  drawSvgChart(q('ana-curr'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.current })) })), 'A');
  drawSvgChart(q('ana-volt'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.voltage })) })), 'V');
  drawSvgChart(q('ana-eng'), ids.map(id => ({ name: id, pts: hist[id].map(p => ({ y: p.energy_consumption })) })), '');
};

const renderSettingsAndDemo = (snap) => {
  const stepInfo = DEMO_STEPS[state.demoStep % DEMO_STEPS.length];
  q('demo-card').innerHTML = `<div class="card-h"><h2 class="card-title">Phase 9 Guided Demonstration Mode</h2><span class="pill cyan">Step ${(state.demoStep % DEMO_STEPS.length)+1}/10</span></div>
    <p style="font-size:13px;color:var(--muted)">Next sequence step: <strong style="color:var(--text)">${esc(stepInfo.title)}</strong></p>
    <div class="bar-track" style="margin-bottom:10px"><div class="bar-fill" style="width:${((state.demoStep % DEMO_STEPS.length) + 1) * 10}%"></div></div>
    <div class="row-actions"><button class="btn primary" onclick="runDemoStep()">Execute Next Demo Step</button><button class="btn amber" onclick="resetDemo()">Reset Demo Fleet</button></div>
    <ol style="font-size:12px;color:var(--muted);margin-top:12px">${DEMO_STEPS.map((s,i)=>`<li style="color:${i===state.demoStep?'var(--cyan)':'var(--muted)'};font-weight:${i===state.demoStep?'700':'400'}">${esc(s.title)}</li>`).join('')}</ol>`;

  const cfg = snap.config_summary || {}, ctrl = snap.intelligence?.user_controls || {}, sim = snap.simulator_status || {};
  const scard = q('settings-card');
  const editingSettings = scard && document.activeElement && scard.contains(document.activeElement) && document.activeElement.tagName === 'INPUT';
  if (!editingSettings) {
    scard.innerHTML = `<div class="card-h"><h2 class="card-title">Fault Thresholds, Frequency &amp; Scenarios</h2></div>
      <div class="kv" style="gap:8px;margin-bottom:10px">
        <span class="k">Temp Warning (&deg;C)</span><input id="s-twarn" type="number" value="${ctrl.temp_warning_c ?? 45}" />
        <span class="k">Temp Critical (&deg;C)</span><input id="s-tcrit" type="number" value="${ctrl.temp_critical_c ?? 58}" />
        <span class="k">SOH RUL Threshold (%)</span><input id="s-soh" type="number" value="${ctrl.soh_threshold_pct ?? 70}" />
        <span class="k">Auto-Inject Invalid Every N</span><input id="s-inv-n" type="number" min="0" value="${sim.inject_invalid_every_n ?? 0}" />
      </div>
      <div class="row-actions" style="margin-bottom:8px"><button class="btn primary" onclick="saveThresholds()">Save Thresholds &amp; Sim Config</button>
        <button class="btn" onclick="simCmd({cmd:'set_frequency',interval_ms:1000})">1s Freq</button>
        <button class="btn" onclick="simCmd({cmd:'set_frequency',interval_ms:2000})">2s Freq</button>
        <button class="btn" onclick="simCmd({cmd:'set_frequency',interval_ms:5000})">5s Freq</button>
      </div>
      <div class="row-actions">
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'overheating',vehicle_id:'EV_002'})">Overheating</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'voltage_drop',vehicle_id:'EV_004'})">Voltage Drop</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'excessive_current',vehicle_id:'EV_002'})">Excessive Current</button>
        <button class="btn amber" onclick="simCmd({cmd:'trigger_scenario',scenario:'cell_imbalance',vehicle_id:'EV_004'})">Cell Imbalance</button>
        <button class="btn red" onclick="simCmd({cmd:'inject_invalid',case:'bad_temperature'})">Sensor Failure (Invalid)</button>
      </div>`;
  }

  q('security-card').innerHTML = `<div class="card-h"><h2 class="card-title">Condense Kafka &amp; Service Control Status (Credentials Redacted)</h2><span class="pill ok">No Secrets in Browser</span></div>
    <pre>${esc(JSON.stringify({ simulator_connection: snap.simulator_connection, config_summary: cfg }, null, 2))}</pre>`;
};

const renderTopStatus = (snap) => {
  const conn = q('top-conn'), st = (snap.connection_status || 'unknown').toUpperCase();
  conn.innerHTML = `<span class="status-dot"></span>STREAM: ${esc(st)}`;
  conn.className = `pill ${snap.connection_status==='connected'?'ok':(snap.connection_status==='reconnecting'?'warn':'bad')}`;

  const simConn = snap.simulator_connection || {};
  const simPill = q('top-sim');
  if (simConn.connected) {
    simPill.innerHTML = `<span class="status-dot"></span>SIM: ${simConn.mode === 'in_process' ? 'LOCAL OK' : 'REMOTE OK'}`;
    simPill.className = 'pill ok';
  } else {
    simPill.innerHTML = `<span class="status-dot"></span>SIM: ${simConn.mode === 'unconfigured_remote' ? 'UNCONFIGURED' : 'UNREACHABLE'}`;
    simPill.className = `pill ${simConn.mode === 'unconfigured_remote' ? 'warn' : 'bad'}`;
  }

  const ssePill = q('top-sse');
  ssePill.innerHTML = `<span class="status-dot"></span>SSE: ${state.sseState.toUpperCase()}`;
  ssePill.className = `pill ${state.sseState === 'live' ? 'ok' : 'warn'}`;

  const banner = q('conn-banner'), bText = q('conn-banner-text');
  if (state.fetchError) {
    banner.className = 'conn-banner error';
    bText.textContent = `Dashboard connection error: ${state.fetchError}`;
  } else if (snap.connection_status === 'disconnected' || snap.connection_status === 'reconnecting') {
    banner.className = 'conn-banner';
    bText.textContent = `Kafka stream ${snap.connection_status}: ${snap.last_error || 'awaiting broker recovery...'}`;
  } else {
    banner.className = 'conn-banner hidden';
  }
};

const renderAll = () => {
  const snap = state.snap;
  if (!snap) return;
  const tot = Number(snap.total_received_events || 0);
  if (tot > state.lastTotalEvents && state.lastTotalEvents > 0) {
    triggerBgPulse('#10b981', 0.65, 0.25);
  }
  state.lastTotalEvents = tot;

  renderTopStatus(snap);

  const alerts = snap.intelligence?.active_alerts || [];
  q('notif-count').textContent = String(alerts.length);
  const badge = q('nav-alert-badge');
  if (badge) {
    badge.textContent = String(alerts.length);
    badge.classList.toggle('show', alerts.length > 0);
  }
  if (alerts.length > state.lastAlertCount) {
    const nb = q('notif-btn');
    nb.classList.remove('bell-shake');
    void nb.offsetWidth;
    nb.classList.add('bell-shake');
    triggerBgPulse('#ef4444', 0.85, 0.2);
  }
  state.lastAlertCount = alerts.length;

  q('notif-list').innerHTML = alerts.map(a => `<div class="card" style="margin-bottom:8px;padding:9px"><div class="card-h"><strong>${esc(a.title)}</strong><span class="pill ${a.severity==='CRITICAL'?'bad':'warn'}">${esc(a.severity)}</span></div><div class="kpi-sub" style="white-space:normal">${esc(a.message)}</div></div>`).join('') || '<div class="kpi-sub">No active alerts.</div>';

  const vids = Object.keys(snap.intelligence?.vehicles || {}).sort();
  const sel = q('global-vehicle'), evSel = q('ev-filter-vid');
  if (sel.options.length !== vids.length + 1) {
    sel.innerHTML = `<option value="ALL">All Vehicles (${vids.length})</option>` + vids.map(v => `<option value="${esc(v)}">${esc(v)}</option>`).join('');
    evSel.innerHTML = `<option value="">All Vehicles</option>` + vids.map(v => `<option value="${esc(v)}">${esc(v)}</option>`).join('');
    sel.value = vids.includes(state.vehicle) ? state.vehicle : 'ALL';
  }

  q('sim-controls-row').innerHTML = `
    <button class="btn emerald" onclick="simCmd({cmd:'start'})">Start</button>
    <button class="btn amber" onclick="simCmd({cmd:'pause'})">Pause</button>
    <button class="btn cyan" onclick="simCmd({cmd:'resume'})">Resume</button>
    <button class="btn red" onclick="simCmd({cmd:'stop'})">Stop</button>
    <button class="btn" onclick="simCmd({cmd:'reset_all'})">Reset All</button>
    <button class="btn primary" onclick="simCmd({cmd:'trigger_scenario',scenario:'overheating',vehicle_id:'EV_002'})">Spike EV_002 Temp</button>
    <button class="btn" onclick="simCmd({cmd:'inject_invalid',case:'soc_out_of_range'})">Inject Invalid Event</button>`;

  if (state.page === 'overview') renderOverview(snap);
  else if (state.page === 'fleet') renderFleet(snap);
  else if (state.page === 'battery') renderBattery(snap);
  else if (state.page === 'charging') renderCharging(snap);
  else if (state.page === 'maintenance') renderMaintenance(snap);
  else if (state.page === 'analytics') renderAnalytics(snap);
  else if (state.page === 'settings') renderSettingsAndDemo(snap);
};

window.jumpToPage = (page) => switchPage(page);
window.setWindowPreset = (min) => {
  state.windowMin = Number(min);
  q('window-filter').value = String(min);
  document.querySelectorAll('#window-seg .seg-btn').forEach(b => b.classList.toggle('active', Number(b.dataset.win) === Number(min)));
  showToast('Window updated', `Showing last ${min} minute(s)`, 'cyan');
  connectSse();
  refreshSnap();
};
window.toggleFx = () => {
  state.fxEnabled = !state.fxEnabled;
  document.body.classList.toggle('fx-off', !state.fxEnabled);
  q('fx-toggle').textContent = state.fxEnabled ? 'FX: ON' : 'FX: OFF';
  showToast('Visual Effects', state.fxEnabled ? 'Ambient grid & 3D tilt enabled' : 'Reduced motion mode active', 'cyan');
};
window.selectVehicle = (vid, page) => { state.vehicle = vid; q('global-vehicle').value = vid; if (page) switchPage(page); else renderAll(); };
window.simCmd = async (payload) => {
  try {
    const res = await postJson('/api/simulator/control', payload);
    if (!res.httpOk || !res.ok) {
      const msg = res.error || `HTTP ${res.httpStatus}`;
      showToast('Simulator Control Failed', msg, 'bad');
      await refreshSnap();
      return false;
    }
    const modeNote = res.remote ? 'remote pod confirmed' : 'local simulator confirmed';
    showToast(`Simulator: ${payload.cmd}`, `${payload.scenario || payload.case || payload.vehicle_id || 'fleet'} (${modeNote})`, payload.scenario ? 'warn' : 'ok');
    triggerBgPulse(payload.scenario ? '#f59e0b' : '#10b981', 0.3, 0.3);
    await refreshSnap();
    return true;
  } catch (err) {
    showToast('Simulator Control Error', err?.message || 'Network request failed', 'bad');
    return false;
  }
};
window.applySelectedScenario = async () => {
  const vid = q('ctrl-target-vid')?.value || 'EV_002';
  const scenario = q('ctrl-scenario')?.value || 'overheating';
  await window.simCmd({ cmd: 'trigger_scenario', scenario, vehicle_id: vid });
};
window.alertAction = async (alert_id, action) => {
  try {
    const res = await postJson('/api/alerts/action', { alert_id, action });
    if (!res.httpOk || !res.ok) {
      showToast('Alert Update Failed', res.error || `Alert ${alert_id} not updated`, 'bad');
      return;
    }
    showToast(`Alert ${action}d`, alert_id, action === 'resolve' ? 'ok' : 'cyan');
    await refreshSnap();
  } catch (err) {
    showToast('Alert Action Failed', err?.message || 'Request failed', 'bad');
  }
};
window.saveChargingConfig = async () => {
  try {
    const payload = {
      target_soc: Number(q('c-target-soc').value),
      max_budget: Number(q('c-budget').value),
      departure_hour: Number(q('c-dep-hr').value),
      tariff: {
        off_peak_rate: Number(q('c-offpeak').value),
        standard_rate: Number(q('c-std').value),
        peak_rate: Number(q('c-peak').value),
      }
    };
    const res = await postJson('/api/charging/config', payload);
    if (!res.httpOk || !res.ok) {
      showToast('Config Rejected', res.error || 'Failed updating charging engine', 'bad');
      return;
    }
    showToast('Charging settings applied', `Target ${payload.target_soc}% before ${String(payload.departure_hour).padStart(2,'0')}:00`, 'ok');
    await refreshSnap();
  } catch (err) {
    showToast('Config Save Error', err?.message || 'Network failure', 'bad');
  }
};
window.saveThresholds = async () => {
  try {
    const res = await postJson('/api/charging/config', {
      temp_warning_c: Number(q('s-twarn').value),
      temp_critical_c: Number(q('s-tcrit').value),
      soh_threshold_pct: Number(q('s-soh').value),
    });
    if (!res.httpOk || !res.ok) {
      showToast('Thresholds Rejected', res.error || 'Update failed', 'bad');
      return;
    }
    const invN = Number(q('s-inv-n')?.value ?? 0);
    await postJson('/api/simulator/control', { cmd: 'configure', inject_invalid_every_n: invN });
    showToast('Fault thresholds saved', `Warn ${q('s-twarn').value}°C / Crit ${q('s-tcrit').value}°C`, 'ok');
    await refreshSnap();
  } catch (err) {
    showToast('Save Thresholds Error', err?.message || 'Network failure', 'bad');
  }
};
window.askAssistant = async (text) => {
  const question = text || q('ai-input').value.trim();
  if (!question) return;
  q('ai-input').value = '';
  const log = q('chat-log');
  log_ui_template.innerHTML += `<div class="msg user"><strong>You:</strong> ${esc(question)}</div>`;
  q('ai-thinking').style.display = 'flex';
  try {
    const data = await postJson('/api/assistant/ask', { question, vehicle_id: state.vehicle === 'ALL' ? null : state.vehicle });
    if (!data.httpOk) {
      log_ui_template.innerHTML += `<div class="msg"><strong>Error:</strong> ${esc(data.error || 'Assistant request failed')}</div>`;
      return;
    }
    log_ui_template.innerHTML += `<div class="msg"><strong>EVision AI:</strong> ${esc(data.answer)}</div>`;
    log_ui_template.scrollTop = log_ui_template.scrollHeight;
    const llmMode = data.provenance?.explanation_mode || 'deterministic_rule_engine';
    q('ai-mode').textContent = data.provenance?.llm_status?.fallback_reason ? `${llmMode} (fallback)` : llmMode;
    q('ai-provenance').textContent = JSON.stringify({ structured_recommendation: data.structured_recommendation, provenance: data.provenance }, null, 2);
  } catch (err) {
    log_ui_template.innerHTML += `<div class="msg"><strong>Error:</strong> ${esc(err?.message || 'Assistant network error')}</div>`;
  } finally {
    q('ai-thinking').style.display = 'none';
  }
};
window.copyProvenance = async () => {
  try {
    await navigator.clipboard.writeText(q('ai-provenance').textContent || '');
    showToast('Provenance JSON copied', 'Ready for inspection', 'ok');
  } catch {
    showToast('Clipboard blocked', 'Select JSON text manually', 'warn');
  }
};
window.runDemoStep = async () => {
  const s = DEMO_STEPS[state.demoStep % DEMO_STEPS.length];
  if (s.action) {
    const ok = await window.simCmd(s.action);
    if (!ok) {
      showToast('Demo Step Simulator Unreachable', 'Check remote simulator link before running simulator actions.', 'bad');
      return;
    }
  }
  if (s.focusVehicle) { state.vehicle = s.focusVehicle; q('global-vehicle').value = s.focusVehicle; }
  switchPage(s.page);
  if (s.ask) await window.askAssistant(s.ask);
  showToast('Demo Step Executed', s.title, 'cyan');
  state.demoStep = (state.demoStep + 1) % DEMO_STEPS.length;
  await refreshSnap();
};
window.resetDemo = async () => {
  state.demoStep = 0; state.vehicle = 'ALL';
  if (await window.simCmd({ cmd: 'reset_all' })) {
    showToast('Demo fleet reset', 'All 5 vehicles restored to baseline', 'ok');
  }
};
window.retryConnection = () => {
  connectSse();
  refreshSnap();
};

const refreshSnap = async () => {
  try {
    const r = await fetch(`/api/snapshot?window=${state.windowMin}`);
    if (!r.ok) throw new Error(`HTTP ${r.status}`);
    state.snap = await r.json();
    state.fetchError = null;
    renderAll();
  } catch (err) {
    state.fetchError = err?.message || 'Unable to fetch /api/snapshot';
    const banner = q('conn-banner'), bText = q('conn-banner-text');
    if (banner && bText) {
      banner.className = 'conn-banner error';
      bText.textContent = `Dashboard connection error: ${state.fetchError}`;
    }
  }
};

const connectSse = () => {
  if (state.es) {
    try { state.es.close(); } catch {}
    state.es = null;
  }
  state.sseState = 'connecting';
  const es = new EventSource(`/api/stream?window=${state.windowMin}`);
  state.es = es;
  es.onopen = () => {
    state.sseState = 'live';
    state.sseDelayMs = 1000;
    state.fetchError = null;
    if (state.snap) renderTopStatus(state.snap);
  };
  es.onmessage = (ev) => {
    try {
      state.snap = JSON.parse(ev.data);
      state.sseState = 'live';
      state.fetchError = null;
      renderAll();
    } catch {}
  };
  es.onerror = () => {
    state.sseState = 'reconnecting';
    if (state.snap) renderTopStatus(state.snap);
    try { es.close(); } catch {}
    state.es = null;
    const waitMs = state.sseDelayMs;
    state.sseDelayMs = Math.min(8000, state.sseDelayMs * 2);
    setTimeout(connectSse, waitMs);
  };
};

document.querySelectorAll('.nav-btn').forEach(b => b.addEventListener('click', () => switchPage(b.dataset.page)));
q('toggle-side').addEventListener('click', () => q('sidebar').classList.toggle('collapsed'));
q('settings-shortcut').addEventListener('click', () => switchPage('settings'));
q('notif-btn').addEventListener('click', () => q('notif-drawer').classList.toggle('open'));
q('close-notif').addEventListener('click', () => q('notif-drawer').classList.remove('open'));
q('global-vehicle').addEventListener('change', (e) => { state.vehicle = e.target.value; renderAll(); });
q('global-search').addEventListener('input', (e) => { state.search = e.target.value.trim(); renderAll(); });
q('window-filter').addEventListener('change', (e) => { window.setWindowPreset(e.target.value); });
q('ev-filter-vid').addEventListener('change', renderAll);
q('ev-filter-type').addEventListener('change', renderAll);
q('ai-send').addEventListener('click', () => window.askAssistant());
q('ai-input').addEventListener('keydown', (e) => { if (e.key === 'Enter') window.askAssistant(); });
q('ai-suggestions').innerHTML = SUGGESTED.map(s => `<button class="btn" onclick="askAssistant(${JSON.stringify(s).replace(/"/g,'&quot;')})">${esc(s)}</button>`).join('');

initAmbientCanvas();
initInteractiveSurfaces();
refreshSnap();
connectSse();
setInterval(() => { if (state.sseState !== 'live') refreshSnap(); }, 2500);
</script>
</body>
</html>
"""


def build_dashboard_html() -> str:
    """Assemble full self-contained industrial EVision AI HTML UI."""
    return _HTML_BODY.replace("__CSS__", _CSS)

# --- dashboard.py ---
"""Thread-safe SSE hub, authenticated HTTP dispatcher, and server for Condense containers."""


import hmac
import json
import queue
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse



class StreamHub:
    """Thread-safe SSE client hub pushing live monitoring snapshots."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: list[queue.Queue[str]] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self._lock:
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def broadcast(self, snapshot: dict[str, Any]) -> None:
        payload = json.dumps(snapshot)
        with self._lock:
            for client_q in list(self._clients):
                if client_q.full():
                    try:
                        client_q.get_nowait()
                    except queue.Empty:
                        pass
                client_q.put_nowait(payload)


def _extract_bearer_or_key(headers: dict[str, str] | None) -> str:
    if not headers:
        return ""
    lowered = {k.lower(): v for k, v in headers.items()}
    auth = lowered.get("authorization", "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return lowered.get("x-api-key", "").strip()


class HttpDispatcher:
    """In-process HTTP request dispatcher usable both by ThreadingHTTPServer and tests."""

    def __init__(
        self,
        monitor: StreamingMonitor,
        json_get_routes: dict[str, Callable[[dict[str, list[str]]], tuple[int, str, bytes]]] | None = None,
        json_post_routes: dict[str, Callable[[bytes], tuple[int, dict[str, Any]]]] | None = None,
        auth_token: str = "",
        protected_paths: set[str] | None = None,
    ) -> None:
        self.monitor = monitor
        self.json_get_routes = dict(json_get_routes or {})
        self.json_post_routes = dict(json_post_routes or {})
        self._auth_token = auth_token
        self._protected_paths = set(protected_paths or set())

    def _is_authorized(self, path: str, headers: dict[str, str] | None) -> bool:
        if not self._auth_token or path not in self._protected_paths:
            return True
        supplied = _extract_bearer_or_key(headers)
        if not supplied:
            return False
        return hmac.compare_digest(supplied.encode("utf-8"), self._auth_token.encode("utf-8"))

    def dispatch_get(self, raw_path: str, headers: dict[str, str] | None = None) -> tuple[int, str, bytes]:
        parsed = urlparse(raw_path)
        path = parsed.path
        query = parse_qs(parsed.query)
        if not self._is_authorized(path, headers):
            return HTTPStatus.UNAUTHORIZED, "application/json", json.dumps(
                {"ok": False, "error": "Unauthorized: invalid or missing API token"}
            ).encode("utf-8")
        if path == "/healthz":
            snap = self.monitor.snapshot()
            return HTTPStatus.OK, "application/json", json.dumps(
                {"status": "ok", "service": snap["service"], "connection_status": snap["connection_status"]}
            ).encode("utf-8")
        if path == "/readyz":
            snap = self.monitor.snapshot()
            code = HTTPStatus.OK if snap["ready"] else HTTPStatus.SERVICE_UNAVAILABLE
            return code, "application/json", json.dumps(
                {"status": "ready" if snap["ready"] else "not_ready", **snap}
            ).encode("utf-8")
        if path == "/metrics":
            return HTTPStatus.OK, "application/json", json.dumps(self.monitor.snapshot()).encode("utf-8")
        handler = self.json_get_routes.get(path)
        if handler is not None:
            return handler(query)
        return HTTPStatus.NOT_FOUND, "application/json", json.dumps({"error": "not_found", "path": path}).encode("utf-8")

    def dispatch_post(self, raw_path: str, body: bytes, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
        path = urlparse(raw_path).path
        if not self._is_authorized(path, headers):
            return HTTPStatus.UNAUTHORIZED, json.dumps(
                {"ok": False, "error": "Unauthorized: invalid or missing API token"}
            ).encode("utf-8")
        handler = self.json_post_routes.get(path)
        if handler is None:
            return HTTPStatus.NOT_FOUND, json.dumps({"error": "not_found", "path": path}).encode("utf-8")
        code, resp_dict = handler(body)
        return code, json.dumps(resp_dict).encode("utf-8")


def start_probe_server(
    port: int,
    dispatcher: HttpDispatcher,
    sse_routes: dict[str, Callable[[BaseHTTPRequestHandler], None]] | None = None,
) -> ThreadingHTTPServer:
    """Start daemon HTTP server wired cleanly to HttpDispatcher and optional SSE streams."""
    streams = dict(sse_routes or {})

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(self, status: int, content_type: str, payload: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            sse_fn = streams.get(path)
            if sse_fn is not None:
                sse_fn(self)
                return
            hdrs = {k: v for k, v in self.headers.items()}
            status, ctype, raw = dispatcher.dispatch_get(self.path, headers=hdrs)
            self._send_bytes(status, ctype, raw)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(max(0, min(length, 65536)))
            hdrs = {k: v for k, v in self.headers.items()}
            status, raw = dispatcher.dispatch_post(self.path, body, headers=hdrs)
            self._send_bytes(status, "application/json", raw)

    server = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True, name=f"http-{port}").start()
    return server

# --- processor.py ---
"""Event processing and runnable Condense service orchestrators (Phases 1-9)."""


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


log_processor = logging.getLogger("evision.processor")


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
        log_processor.info(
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
            log_processor.warning("Optional intelligence topic delivery skipped/failed (%s): %s", topic, self.transport.last_error)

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
            log_processor.info("Duplicate event skipped: %s", result.duplicate_reason)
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
        log_processor.info(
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
        log_processor.info(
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

if __name__ == "__main__":
    run_simulator()
