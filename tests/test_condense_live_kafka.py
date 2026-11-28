"""Live Condense Kafka end-to-end streaming test (Phases 1-8).

Skipped by default unless RUN_KAFKA_E2E=1.
Verifies live Condense cluster ingestion -> validation/normalization -> processing ->
output routing using topics present on the cluster (explicitly checking whether new
topics exist or existing cluster fallback topics must be configured via ENV).
"""

from __future__ import annotations

import json
import os
import time
import uuid
from typing import Any

import pytest
from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient

from shared.evision_core.config import load_config
from shared.evision_core.generator import EVFleetSimulator
from shared.evision_core.processor import UiMonitoringService, ValidatorService
from shared.evision_core.streaming import KafkaTransport

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_KAFKA_E2E") != "1",
    reason="Set RUN_KAFKA_E2E=1 to execute live Condense Kafka streaming E2E verification",
)


def _fetch_by_event_id(cfg: Any, topic: str, target_ids: set[str], timeout_sec: float = 20.0) -> dict[str, dict]:
    c = Consumer(
        {
            **cfg.base_kafka_config(),
            "group.id": f"{cfg.kafka_sasl_username}_e2e_verify_{uuid.uuid4().hex[:6]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    meta = c.list_topics(topic, timeout=10).topics[topic]
    c.assign([TopicPartition(topic, pid, OFFSET_BEGINNING) for pid in meta.partitions])
    found: dict[str, dict] = {}
    deadline = time.time() + timeout_sec
    try:
        while time.time() < deadline and len(found) < len(target_ids):
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                data = json.loads(msg.value().decode("utf-8"))
            except Exception:
                continue
            eid = data.get("event_id")
            if eid in target_ids:
                found[eid] = data
    finally:
        c.close()
    return found


def test_condense_live_kafka_streaming_end_to_end() -> None:
    cfg = load_config()
    e2e_group = f"{cfg.kafka_sasl_username}_e2e_val_{uuid.uuid4().hex[:6]}"
    cfg = type(cfg)(**{**cfg.__dict__, "kafka_consumer_group": e2e_group})
    admin = AdminClient(cfg.base_kafka_config())
    md = admin.list_topics(timeout=15)
    existing = set(md.topics.keys())
    required = {cfg.topic_raw, cfg.topic_processed, cfg.topic_invalid}
    missing = sorted(required - existing)
    assert not missing, f"Missing Kafka topics on Condense cluster: {missing}"

    transport = KafkaTransport(cfg)
    sim = EVFleetSimulator(seed=101)
    valid_batch = sim.step_batch(dt_sec=2.0)
    expected_valid_ids = {ev["event_id"] for ev in valid_batch}

    invalid_ev = dict(valid_batch[0])
    invalid_ev["event_id"] = f"evt-invalid-{uuid.uuid4().hex[:8]}"
    invalid_ev["soc"] = 188.0

    # Assign raw partitions deterministically from current high-watermarks
    probe = Consumer({**cfg.base_kafka_config(), "group.id": f"{e2e_group}_wm"})
    raw_parts = md.topics[cfg.topic_raw].partitions
    tails = [
        TopicPartition(cfg.topic_raw, pid, probe.get_watermark_offsets(TopicPartition(cfg.topic_raw, pid), timeout=10)[1])
        for pid in raw_parts
    ]
    probe.close()

    for ev in valid_batch:
        assert transport.produce_bytes(cfg.topic_raw, ev["vehicle_id"], json.dumps(ev).encode("utf-8"))
    assert transport.produce_bytes(cfg.topic_raw, invalid_ev["vehicle_id"], json.dumps(invalid_ev).encode("utf-8"))
    # Duplicate transmission check
    assert transport.produce_bytes(cfg.topic_raw, valid_batch[0]["vehicle_id"], json.dumps(valid_batch[0]).encode("utf-8"))

    val = ValidatorService(cfg, transport, enable_downstream_routing=True)
    transport._topics = [cfg.topic_raw]
    transport._group_id = e2e_group
    transport._consumer = transport._make_consumer({
        **cfg.base_kafka_config(),
        "group.id": e2e_group,
        "enable.auto.commit": False,
        "auto.offset.reset": "latest",
    })
    transport._consumer.assign(tails)
    val._subscribed = True
    val.monitor.set_ready(True)

    deadline = time.time() + 25.0
    while time.time() < deadline:
        val.run_once(timeout_sec=0.5)
        snap = val.monitor.snapshot()
        if snap["valid_events"] >= 5 and snap["invalid_events"] >= 1 and snap["duplicate_events"] >= 1:
            break

    snap = val.monitor.snapshot()
    transport.close()

    assert snap["valid_events"] >= 5
    assert snap["invalid_events"] >= 1
    assert snap["duplicate_events"] >= 1

    processed = _fetch_by_event_id(cfg, cfg.topic_processed, expected_valid_ids)
    assert len(processed) == 5

    # Feed processed events directly into UI intelligence consumer check
    ui_mem = UiMonitoringService(cfg, KafkaTransport(cfg))
    for ev in processed.values():
        assert ui_mem.ingest_record(cfg.topic_processed, json.dumps(ev).encode("utf-8"))
    assert ui_mem.snapshot()["intelligence"]["summary"]["active_vehicles"] == 5
    ui_mem.transport.close()

    invalid = _fetch_by_event_id(cfg, cfg.topic_invalid, {invalid_ev["event_id"]})
    assert len(invalid) == 1
    assert invalid[invalid_ev["event_id"]]["validation_status"] == "invalid"
