"""The pilot pipeline: front -> Kafka -> enricher -> Postgres on a profile."""

from __future__ import annotations

from pathlib import Path

import pytest

from mqsim import Node, ProfileProducer, load_experiment
from mqsim.prometheus import mq_series

PILOT_DIR = Path(__file__).resolve().parents[1] / "examples" / "pilot"


def load_pilot():
    return load_experiment(*sorted(PILOT_DIR.glob("*.yaml")))


def accepted(node: Node) -> float:
    return node.usage.messages


def test_pilot_topology_and_profile():
    built = load_pilot()

    assert set(built.nodes) == {"enricher", "ingest", "kafka", "postgres"}
    producer = built.producer("load")
    assert isinstance(producer, ProfileProducer)
    assert producer.workload.ticks == 90
    assert producer.workload.columns[0].name == "publish"
    assert producer.workload.total_requests() == 6900
    assert producer.stop == pytest.approx(90.0)


def test_profile_row_i_feeds_tick_i():
    built = load_pilot()
    ingest = built.node("ingest")

    built.run(1)
    assert accepted(ingest) == 20  # row 0

    built.run(15)  # ticks 1..15: rows 1..15
    assert accepted(ingest) == 15 * 20 + 40


def test_front_answers_202_after_the_broker_accepts():
    built = load_pilot()
    built.run(3)

    accepted = [
        sample
        for sample in built.manager.series_samples("ingest", "http_requests_total")
        if dict(sample.labels).get("code") == "202"
    ]

    # Rows 0 and 1 were accepted; their 202s are recorded one tick later
    # when the broker write result comes back (40 by the end of tick 2).
    assert accepted[-1].value == 40
    assert not built.manager.series_samples("ingest", "platform_events_rejected_total")


def test_end_to_end_latency_starts_at_the_front():
    built = load_pilot()
    built.run(4)

    durations = built.manager.series_samples(
        "postgres", "platform_event_end_to_end_seconds"
    )

    # Front accepts at t=0; the write lands at t=3 after three hop hand-offs.
    # One observation is recorded per event.
    assert len(durations) == 20
    assert {sample.value for sample in durations} == {3.0}
    assert built.manager.series_samples("postgres", "platform_events_sla_total")


def test_full_run_exports_the_mq_view_used_for_comparison():
    built = load_pilot()
    built.run(120)

    samples = mq_series(built.manager)
    names = {sample.name for sample in samples}
    expected = {
        "mq:load_rps:rate30s",
        "mq:http_rps:rate30s",
        "mq:load_failed:ratio_rate30s",
        "mq:load_latency_seconds:p95",
        "mq:http_latency_seconds:p95",
        "mq:kafka_lag",
        "mq:kafka_produce_messages:rate30s",
        "mq:db_operations:rate30s",
        "mq:biz_events_processed:rate1m",
        "mq:biz_end_to_end_seconds:p95",
    }
    assert expected <= names
    assert all(0.0 <= sample.timestamp <= 120.0 for sample in samples)

    # Read capacity exceeds the largest profile row, so the broker never lags.
    lag = [sample.value for sample in samples if sample.name == "mq:kafka_lag"]
    assert lag and max(lag) == 0.0
