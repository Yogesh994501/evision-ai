"""Unified EV Telemetry, Battery Health, Smart Charging, and Maintenance Engine."""

from __future__ import annotations

import math
import statistics
import threading
import uuid
from bisect import insort
from collections import Counter, deque
from datetime import datetime, timezone
from typing import Any

from shared.evision_core.config import AppConfig
from shared.evision_core.models import utc_now_iso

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
