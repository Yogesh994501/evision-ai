"""Synthetic 5-vehicle physics-correlated EV telemetry generator (Phases 1-9)."""

from __future__ import annotations

import copy
import json
import math
import random
import threading
import uuid
from dataclasses import dataclass
from typing import Any

from shared.evision_core.models import utc_now_iso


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
