"""Phase 7 Explainable AI Decision Intelligence Assistant."""

from __future__ import annotations

import json
import urllib.request
from typing import Any

from shared.evision_core.config import AppConfig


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
