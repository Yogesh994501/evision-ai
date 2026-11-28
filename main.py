"""Unified EVision AI CLI entrypoint supporting standalone or full local streaming."""

from __future__ import annotations

import argparse
import threading

from shared.evision_core.config import load_config
from shared.evision_core.monitoring import configure_logging
from shared.evision_core.processor import (
    SimulatorService,
    UiMonitoringService,
    ValidatorService,
    run_simulator,
    run_ui_probe,
    run_validator,
)
from shared.evision_core.streaming import KafkaTransport


def run_all() -> None:
    """Run simulator, validator/intelligence processor, and dashboard over Kafka."""
    configure_logging()
    cfg = load_config()
    stop = threading.Event()
    sim = SimulatorService(cfg, KafkaTransport(cfg))
    val = ValidatorService(cfg, KafkaTransport(cfg))
    ui = UiMonitoringService(cfg, KafkaTransport(cfg), simulator=sim)

    threads = [
        threading.Thread(target=val.run_forever, args=(stop,), daemon=True, name="validator"),
        threading.Thread(target=ui.run_forever, args=(stop,), daemon=True, name="dashboard"),
        threading.Thread(target=sim.run_forever, args=(stop,), daemon=True, name="simulator"),
    ]
    for t in threads:
        t.start()
    try:
        while not stop.is_set():
            stop.wait(1.0)
    except KeyboardInterrupt:
        stop.set()
    for t in threads:
        t.join(timeout=5.0)


def main() -> None:
    parser = argparse.ArgumentParser(description="EVision AI Condense streaming runner")
    parser.add_argument(
        "--role",
        choices=("simulator", "validator", "ui", "all"),
        default="validator",
        help="Service role to run",
    )
    args = parser.parse_args()
    if args.role == "simulator":
        run_simulator()
    elif args.role == "ui":
        run_ui_probe()
    elif args.role == "all":
        run_all()
    else:
        run_validator()


if __name__ == "__main__":
    main()
