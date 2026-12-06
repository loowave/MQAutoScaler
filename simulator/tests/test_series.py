"""Labelled Prometheus-style series: recording, retention and collection."""

from __future__ import annotations

import pytest

from mqsim import ExperimentManager, Node, ObservationStore


def test_labels_are_kept_in_canonical_order():
    store = ObservationStore()
    store.record_series(0.0, "requests_total", 1, {"route": "/events", "code": "202"})

    sample = store.series_samples("requests_total")[0]

    assert sample.labels == (("code", "202"), ("route", "/events"))
    assert sample.label_dict() == {"code": "202", "route": "/events"}


def test_record_series_many_shares_timestamp_and_labels():
    store = ObservationStore()
    store.record_series_many(
        2.0, "latency_seconds", [0.1, 0.2, 0.3], labels={"service": "ingest"}
    )

    samples = store.series_samples("latency_seconds")

    assert [sample.value for sample in samples] == [0.1, 0.2, 0.3]
    assert {sample.timestamp for sample in samples} == {2.0}
    assert {sample.labels for sample in samples} == {(("service", "ingest"),)}


def test_series_retention_uses_simulated_time():
    store = ObservationStore(retention=5.0)
    store.record_series(0.0, "counter_total", 1)
    store.record_series(3.0, "counter_total", 2)
    store.record_series(6.0, "counter_total", 3)

    assert [
        sample.timestamp for sample in store.series_samples("counter_total")
    ] == [3.0, 6.0]


def test_latest_series_flattens_labels_into_the_key():
    store = ObservationStore()
    store.record_series(0.0, "requests_total", 5, {"code": "200"})

    assert store.latest_series() == {"requests_total{code=200}": 5.0}


def test_counters_accumulate_per_label_set():
    node = Node("n")

    assert node.record_counter(0.0, "requests_total", 3, code="200") == 3
    assert node.record_counter(1.0, "requests_total", 4, code="200") == 7
    assert node.record_counter(1.0, "requests_total", 2, code="503") == 2

    samples = node.observations.series_samples("requests_total")
    assert [(sample.value, dict(sample.labels)) for sample in samples] == [
        (3.0, {"code": "200"}),
        (7.0, {"code": "200"}),
        (2.0, {"code": "503"}),
    ]


def test_manager_collects_labelled_samples_from_every_node():
    node = Node("n")
    manager = ExperimentManager(tick=1.0)
    manager.add_node(node)

    node.record_counter(0.0, "requests_total", 1, code="200")
    manager.run(1)
    node.record_counter(1.0, "requests_total", 1, code="200")
    manager.run(1)

    samples = manager.series_samples("n", "requests_total")
    assert [sample.timestamp for sample in samples] == [0.0, 1.0]
    assert [sample.value for sample in samples] == [1.0, 2.0]


def test_gauges_keep_every_recorded_sample_until_the_exporter_collapses_them():
    node = Node("n")
    node.record_gauge(0.0, "lag", 1.0)
    node.record_gauge(0.0, "lag", 0.0)

    samples = node.observations.series_samples("lag")
    assert [sample.value for sample in samples] == [1.0, 0.0]


def test_observation_clock_cannot_move_backwards_for_series():
    store = ObservationStore()
    store.record_series(5.0, "m", 1.0)
    with pytest.raises(ValueError, match="cannot move backwards"):
        store.record_series(4.0, "m", 2.0)
