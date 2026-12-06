"""Prometheus materialisation, read views and the stand's ``mq:*`` rules."""

from __future__ import annotations

import math
from types import SimpleNamespace

import pytest

from mqsim import SeriesSample
from mqsim.observations import normalize_labels
from mqsim.prometheus import (
    MQRules,
    RawView,
    collect_samples,
    default_targets,
    format_le,
    histogram_quantile,
    materialize,
    rate_at,
    value_at,
)


def labelled(name: str, value: float, timestamp: float = 0.0, **labels: str):
    return SeriesSample(timestamp, name, value, normalize_labels(labels))


def index(samples):
    return {(sample.name, sample.labels): sample.value for sample in samples}


# -- materialisation --------------------------------------------------------


def test_counters_collapse_to_the_last_sample_per_timestamp():
    points = materialize(
        [
            labelled("requests_total", 1, 0.0, code="200"),
            labelled("requests_total", 2, 0.0, code="200"),
            labelled("requests_total", 3, 1.0, code="200"),
        ]
    )

    assert [(sample.timestamp, sample.value) for sample in points] == [
        (0.0, 2.0),
        (1.0, 3.0),
    ]


def test_histograms_expand_into_cumulative_buckets():
    points = index(materialize([labelled("http_request_duration_seconds", 0.3)]))

    assert points[("http_request_duration_seconds_bucket", (("le", "0.25"),))] == 0.0
    assert points[("http_request_duration_seconds_bucket", (("le", "0.5"),))] == 1.0
    assert points[("http_request_duration_seconds_bucket", (("le", "+Inf"),))] == 1.0
    assert points[("http_request_duration_seconds_sum", ())] == pytest.approx(0.3)
    assert points[("http_request_duration_seconds_count", ())] == 1.0


def test_histograms_accumulate_across_timestamps():
    points = index(
        materialize(
            [
                labelled("http_request_duration_seconds", 0.3, 0.0),
                labelled("http_request_duration_seconds", 0.1, 1.0),
            ]
        )
    )

    buckets_at_1 = {
        dict(sample.labels)["le"]: sample.value
        for sample in materialize(
            [
                labelled("http_request_duration_seconds", 0.3, 0.0),
                labelled("http_request_duration_seconds", 0.1, 1.0),
            ]
        )
        if sample.timestamp == 1.0 and sample.name.endswith("_bucket")
    }
    assert buckets_at_1["0.1"] == 1.0
    assert buckets_at_1["0.25"] == 1.0
    assert buckets_at_1["0.5"] == 2.0
    assert buckets_at_1["+Inf"] == 2.0
    assert points[("http_request_duration_seconds_count", ())] == 2.0
    assert points[("http_request_duration_seconds_sum", ())] == pytest.approx(0.4)


def test_format_le_matches_prometheus_text():
    assert format_le(0.25) == "0.25"
    assert format_le(1.0) == "1"
    assert format_le(2.5) == "2.5"
    assert format_le(math.inf) == "+Inf"


# -- target labels ----------------------------------------------------------


def test_default_targets_name_the_service_after_the_node():
    manager = SimpleNamespace(series={"ingest": [], "kafka": []})

    assert default_targets(manager) == {
        "ingest": {"namespace": "platform", "service": "ingest", "workload": "ingest"},
        "kafka": {"namespace": "platform", "service": "kafka", "workload": "kafka"},
    }


def test_default_targets_apply_node_label_overrides():
    manager = SimpleNamespace(
        series={"ingest": []},
        nodes={
            "ingest": SimpleNamespace(
                labels={"service": "ingest-http", "namespace": "ads"}
            )
        },
    )

    assert default_targets(manager) == {
        "ingest": {
            "namespace": "ads",
            "service": "ingest-http",
            "workload": "ingest",
        }
    }


def test_collect_samples_merges_target_labels_without_overriding_series_labels():
    manager = SimpleNamespace(
        series={"kafka": [labelled("producer_send_seconds", 0.01, service="ingest")]}
    )

    samples = collect_samples(
        manager, {"kafka": {"namespace": "platform", "service": "kafka"}}
    )

    assert samples[0].label_dict() == {
        "namespace": "platform",
        "service": "ingest",
    }


# -- read views -------------------------------------------------------------


def test_value_at_returns_the_last_point_at_or_before_the_timestamp():
    points = ((0.0, 0.0), (10.0, 100.0))

    assert value_at(points, 5.0) == 0.0
    assert value_at(points, 10.0) == 100.0
    assert value_at(points, -1.0) is None


def test_rate_at_divides_the_increase_by_the_window():
    points = ((0.0, 0.0), (10.0, 100.0))

    assert rate_at(points, 10, 10.0) == pytest.approx(10.0)
    assert rate_at(points, 10, 5.0) is None


def test_raw_view_selects_by_name_and_labels():
    view = RawView(
        [
            labelled("requests_total", 1, 0.0, service="ingest", code="200"),
            labelled("requests_total", 2, 0.0, service="kafka", code="500"),
        ]
    )

    selected = view.select("requests_total", match={"service": "ingest"})

    assert [key.label_dict() for key, _ in selected] == [
        {"code": "200", "service": "ingest"}
    ]


def test_histogram_quantile_interpolates_between_buckets():
    buckets = {0.1: 0.0, 0.5: 5.0, math.inf: 10.0}

    assert histogram_quantile(0.5, buckets) == pytest.approx(0.5)
    assert histogram_quantile(0.5, {}) is None
    assert histogram_quantile(0.5, {0.1: 0.0, math.inf: 0.0}) is None


# -- recording rules --------------------------------------------------------


def http_counter_points():
    return [
        labelled("http_requests_total", 0.0, 0.0, service="ingest", code="202"),
        labelled("http_requests_total", 300.0, 30.0, service="ingest", code="202"),
    ]


def test_http_rps_and_availability_rules():
    rules = MQRules(RawView(http_counter_points()))

    values = index(rules.evaluate(30.0))

    assert values[
        ("mq:http_rps:rate30s", (("service", "ingest"),))
    ] == pytest.approx(10.0)
    assert values[
        ("mq:availability:ratio_rate30s", (("service", "ingest"),))
    ] == pytest.approx(1.0)
    # A zero error ratio is not a violation.
    assert values[("mq:slo_violation", ())] == 0.0


def test_error_ratio_counts_5xx_responses():
    samples = http_counter_points() + [
        labelled("http_requests_total", 0.0, 0.0, service="ingest", code="503"),
        labelled("http_requests_total", 300.0, 30.0, service="ingest", code="503"),
    ]
    rules = MQRules(RawView(samples))

    values = index(rules.evaluate(30.0))

    assert values[
        ("mq:http_errors:ratio_rate30s", (("service", "ingest"),))
    ] == pytest.approx(0.5)
    assert values[
        ("mq:slo_availability_violation", (("service", "ingest"),))
    ] == 1.0


def test_rules_omit_series_without_inputs():
    values = index(MQRules(RawView([])).evaluate(0.0))

    assert values == {}
