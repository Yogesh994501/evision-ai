"""Environment, topic, threshold, tariff, and security configuration for EVision AI."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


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
            "llm_configured": bool(self.llm_api_key),
            "llm_provider": self.llm_provider if self.llm_api_key else "deterministic_rule_engine",
            "topic_raw": self.topic_raw,
            "topic_processed": self.topic_processed,
            "topic_invalid": self.topic_invalid,
            "topic_enriched": self.topic_enriched,
            "topic_alerts_warning": self.topic_alerts_warning,
            "topic_alerts_critical": self.topic_alerts_critical,
            "topic_charging_recs": self.topic_charging_recs,
            "topic_maintenance_pred": self.topic_maintenance_pred,
        }


def load_config(env_file: str | Path | None = None) -> AppConfig:
    """Load configuration from environment variables with optional local .env fallback."""
    dotenv_path = Path(env_file) if env_file else _default_dotenv_path()
    file_vars = _read_dotenv(dotenv_path)

    def get(key: str, default: str = "") -> str:
        return os.environ.get(key, file_vars.get(key, default)).strip()

    user = get("KAFKA_SASL_USERNAME", "ai-alpha")
    llm_key = get("LLM_API_KEY") or get("OPENAI_API_KEY") or get("GEMINI_API_KEY") or get("GOOGLE_API_KEY")
    llm_provider = "gemini" if (get("GEMINI_API_KEY") or get("GOOGLE_API_KEY")) else ("openai" if get("OPENAI_API_KEY") else "custom")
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
    )
