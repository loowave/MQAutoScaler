"""Prometheus-style materialisation and the stand's ``mq:*`` recording rules.

The simulator records labelled samples with the raw metric names the stand's
services and exporters produce (``http_requests_total``,
``consumer_wait_seconds``, ``kafka_consumergroup_lag``, ...).  This module turns
them into two views:

``materialize``
    Raw Prometheus series: counters and gauges as recorded, histograms expanded
    into cumulative ``_bucket``/``_sum``/``_count`` series.  Target labels such
    as ``service``, ``namespace`` and ``workload`` are merged in from the node
    id, because Prometheus attaches them during scraping.

``MQRules``
    The recording rules from the stand's ``rules.yaml``, evaluated in Python on
    a regular timestamp grid.  Only the rules that have inputs in the pilot
    pipeline are implemented; series without data are simply absent, as in
    Prometheus.

Two literal deviations from the stand's rules are intentional: the broker idle
gauge is already broker-only here (the stand subtracts the controller pool), and
``histogram_quantile`` reads ``_bucket`` series rather than the raw histogram
name.  Both are documented in ``PILOT.md``.
"""

from __future__ import annotations

import math
from bisect import bisect_left
from dataclasses import dataclass
from typing import Callable, Iterable, Mapping, Sequence

from .observations import SeriesSample, normalize_labels

FAST_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)
SLOW_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0)

# Raw names the simulator records as observations; the exporter expands them.
HISTOGRAMS: dict[str, tuple[float, ...]] = {
    "http_request_duration_seconds": FAST_BUCKETS,
    "consumer_processing_seconds": FAST_BUCKETS,
    "consumer_wait_seconds": SLOW_BUCKETS,
    "producer_send_seconds": FAST_BUCKETS,
    "db_operation_duration_seconds": FAST_BUCKETS,
    "db_pool_acquire_seconds": FAST_BUCKETS,
    "external_call_duration_seconds": FAST_BUCKETS,
    "platform_event_end_to_end_seconds": SLOW_BUCKETS,
    "k6_http_req_duration_seconds": FAST_BUCKETS,
}


@dataclass(frozen=True)
class SeriesKey:
    """Identity of one Prometheus series: metric name and label set."""

    name: str
    labels: tuple[tuple[str, str], ...] = ()

    def label_dict(self) -> dict[str, str]:
        return dict(self.labels)

    def with_extra(self, **labels: str) -> "SeriesKey":
        merged = dict(self.labels)
        merged.update(labels)
        return SeriesKey(self.name, normalize_labels(merged))


# ---------------------------------------------------------------------------
# Collection and materialisation
# ---------------------------------------------------------------------------


def default_targets(manager) -> dict[str, dict[str, str]]:
    """Scrape-style labels for every node.

    Prometheus attaches ``namespace``, ``service`` and ``workload`` during
    scraping.  The node id supplies the defaults; ``labels`` configured on a
    node overrides them so simulator series can match the stand's labels.
    """
    nodes = getattr(manager, "nodes", {})
    targets: dict[str, dict[str, str]] = {}
    for node_id in manager.series:
        base = {"namespace": "platform", "service": node_id, "workload": node_id}
        node = nodes.get(node_id)
        if node is not None:
            base.update(getattr(node, "labels", {}) or {})
        targets[node_id] = base
    return targets


def collect_samples(
    manager, targets: Mapping[str, Mapping[str, str]] | None = None
) -> list[SeriesSample]:
    """All labelled samples held by the manager with target labels merged in."""
    targets = default_targets(manager) if targets is None else targets
    merged: list[SeriesSample] = []
    for node_id, samples in manager.series.items():
        base = targets.get(node_id, {})
        for sample in samples:
            labels = dict(base)
            labels.update(sample.label_dict())
            merged.append(
                SeriesSample(
                    sample.timestamp, sample.name, sample.value, normalize_labels(labels)
                )
            )
    merged.sort(key=lambda item: (item.timestamp, item.name, item.labels))
    return merged


def materialize(
    samples: Iterable[SeriesSample],
    *,
    histograms: Mapping[str, Sequence[float]] = HISTOGRAMS,
) -> list[SeriesSample]:
    """Expand raw observations into Prometheus series points."""
    grouped: dict[SeriesKey, list[SeriesSample]] = {}
    for sample in samples:
        grouped.setdefault(SeriesKey(sample.name, sample.labels), []).append(sample)

    out: list[SeriesSample] = []
    for key, items in grouped.items():
        items.sort(key=lambda sample: sample.timestamp)
        bounds = histograms.get(key.name)
        if bounds is None:
            out.extend(_collapse_last(items, key))
        else:
            out.extend(_materialize_histogram(items, key, bounds))
    out.sort(key=lambda sample: (sample.timestamp, sample.name, sample.labels))
    return out


def _collapse_last(items: list[SeriesSample], key: SeriesKey) -> list[SeriesSample]:
    out: list[SeriesSample] = []
    index = 0
    total = len(items)
    while index < total:
        timestamp = items[index].timestamp
        value = items[index].value
        index += 1
        while index < total and items[index].timestamp == timestamp:
            value = items[index].value
            index += 1
        out.append(SeriesSample(timestamp, key.name, value, key.labels))
    return out


def _materialize_histogram(
    items: list[SeriesSample], key: SeriesKey, bounds: Sequence[float]
) -> list[SeriesSample]:
    bounds = tuple(sorted(float(bound) for bound in bounds))
    # ``exact[j]`` for j < len(bounds) counts observations <= bounds[j];
    # the last slot is the +Inf bucket.
    exact = [0] * (len(bounds) + 1)
    out: list[SeriesSample] = []
    total = 0.0
    count = 0
    current: float | None = None

    def flush(timestamp: float) -> None:
        for position, bound in enumerate(bounds):
            out.append(
                SeriesSample(
                    timestamp,
                    key.name + "_bucket",
                    float(exact[position]),
                    key.labels + (("le", format_le(bound)),),
                )
            )
        out.append(
            SeriesSample(
                timestamp,
                key.name + "_bucket",
                float(exact[-1]),
                key.labels + (("le", "+Inf"),),
            )
        )
        out.append(SeriesSample(timestamp, key.name + "_sum", total, key.labels))
        out.append(SeriesSample(timestamp, key.name + "_count", float(count), key.labels))

    for sample in items:
        if current is not None and sample.timestamp != current:
            flush(current)
        current = sample.timestamp
        total += sample.value
        count += 1
        start = bisect_left(bounds, sample.value)
        for position in range(start, len(exact)):
            exact[position] += 1
    if current is not None:
        flush(current)
    return out


def format_le(bound: float) -> str:
    """Canonical text of a bucket boundary, matching Prometheus' ``0.25`` form."""
    if math.isinf(bound):
        return "+Inf"
    text = format(bound, "g")
    return text


# ---------------------------------------------------------------------------
# Read views over materialised series
# ---------------------------------------------------------------------------


class RawView:
    """Indexed raw series: metric name plus label set to sorted points."""

    def __init__(self, samples: Iterable[SeriesSample] = ()) -> None:
        grouped: dict[SeriesKey, list[tuple[float, float]]] = {}
        for sample in samples:
            key = SeriesKey(sample.name, sample.labels)
            grouped.setdefault(key, []).append((sample.timestamp, sample.value))
        self._series: dict[SeriesKey, tuple[tuple[float, float], ...]] = {}
        for key, points in grouped.items():
            points.sort()
            collapsed: list[tuple[float, float]] = []
            for timestamp, value in points:
                if collapsed and collapsed[-1][0] == timestamp:
                    collapsed[-1] = (timestamp, value)
                else:
                    collapsed.append((timestamp, value))
            self._series[key] = tuple(collapsed)

    def keys(self) -> Iterable[SeriesKey]:
        return self._series.keys()

    def points(self, key: SeriesKey) -> tuple[tuple[float, float], ...]:
        return self._series.get(key, ())

    def select(
        self,
        name: str,
        *,
        match: Mapping[str, str] | None = None,
        predicate: Callable[[Mapping[str, str]], bool] | None = None,
    ) -> list[tuple[SeriesKey, tuple[tuple[float, float], ...]]]:
        selected = []
        for key, points in self._series.items():
            if key.name != name:
                continue
            labels = key.label_dict()
            if match is not None and any(
                labels.get(label) != value for label, value in match.items()
            ):
                continue
            if predicate is not None and not predicate(labels):
                continue
            selected.append((key, points))
        return selected

    def timestamps(self) -> tuple[float, ...]:
        stamps = {
            timestamp for points in self._series.values() for timestamp, _ in points
        }
        return tuple(sorted(stamps))

    def __len__(self) -> int:
        return len(self._series)


def value_at(points: Sequence[tuple[float, float]], timestamp: float) -> float | None:
    """Last sample at or before ``timestamp`` (binary search on the grid)."""
    low, high = 0, len(points)
    while low < high:
        middle = (low + high) // 2
        if points[middle][0] <= timestamp + 1e-9:
            low = middle + 1
        else:
            high = middle
    return points[low - 1][1] if low else None


def rate_at(
    points: Sequence[tuple[float, float]], window: float, timestamp: float
) -> float | None:
    """Counter increase over ``window`` divided by the window."""
    current = value_at(points, timestamp)
    previous = value_at(points, timestamp - window)
    if current is None or previous is None:
        return None
    return (current - previous) / window


def histogram_quantile(quantile: float, buckets: Mapping[float, float]) -> float | None:
    """Prometheus' linear interpolation over cumulative bucket counts."""
    if not buckets:
        return None
    total = buckets.get(math.inf)
    if total is None or total <= 0:
        return None
    finite = sorted(
        (bound, value) for bound, value in buckets.items() if not math.isinf(bound)
    )
    if not finite:
        return None
    rank = quantile * total
    previous_bound = 0.0
    previous_value = 0.0
    for bound, value in finite:
        if value >= rank:
            if value == previous_value:
                return bound
            fraction = (rank - previous_value) / (value - previous_value)
            return previous_bound + (bound - previous_bound) * fraction
        previous_bound, previous_value = bound, value
    return finite[-1][0]


# ---------------------------------------------------------------------------
# Recording rules
# ---------------------------------------------------------------------------


class MQRules:
    """Evaluate the pilot subset of the stand's recording rules."""

    def __init__(self, raw: RawView) -> None:
        self.raw = raw

    def evaluate(self, timestamp: float) -> list[SeriesSample]:
        out: dict[SeriesKey, float] = {}
        self._http(timestamp, out)
        self._consumers(timestamp, out)
        self._broker(timestamp, out)
        self._storage(timestamp, out)
        self._business(timestamp, out)
        self._load(timestamp, out)
        self._slo(timestamp, out)
        return [
            SeriesSample(timestamp, key.name, value, key.labels)
            for key, value in sorted(
                out.items(), key=lambda item: (item[0].name, item[0].labels)
            )
            if math.isfinite(value)
        ]

    def view(self, timestamps: Iterable[float] | None = None) -> RawView:
        stamps = self.raw.timestamps() if timestamps is None else tuple(timestamps)
        samples: list[SeriesSample] = []
        for timestamp in stamps:
            samples.extend(self.evaluate(timestamp))
        return RawView(samples)

    # -- primitives ----------------------------------------------------

    def _aggregate(
        self,
        name: str,
        group_by: tuple[str, ...],
        timestamp: float,
        *,
        window: float | None = None,
        match: Mapping[str, str] | None = None,
        predicate: Callable[[Mapping[str, str]], bool] | None = None,
    ) -> dict[tuple[str, ...], float]:
        totals: dict[tuple[str, ...], float] = {}
        for key, points in self.raw.select(name, match=match, predicate=predicate):
            labels = key.label_dict()
            value = (
                rate_at(points, window, timestamp)
                if window is not None
                else value_at(points, timestamp)
            )
            if value is None:
                continue
            group = tuple(labels.get(label, "") for label in group_by)
            totals[group] = totals.get(group, 0.0) + value
        return totals

    def _quantile(
        self,
        name: str,
        group_by: tuple[str, ...],
        timestamp: float,
        quantile: float,
        window: float,
    ) -> dict[tuple[str, ...], float]:
        buckets: dict[tuple[str, ...], dict[float, float]] = {}
        for key, points in self.raw.select(name + "_bucket"):
            labels = key.label_dict()
            rate = rate_at(points, window, timestamp)
            if rate is None:
                continue
            bound = _parse_le(labels.get("le", ""))
            group = tuple(labels.get(label, "") for label in group_by)
            bucket_rates = buckets.setdefault(group, {})
            bucket_rates[bound] = bucket_rates.get(bound, 0.0) + rate
        results: dict[tuple[str, ...], float] = {}
        for group, bucket_rates in buckets.items():
            value = histogram_quantile(quantile, bucket_rates)
            if value is not None:
                results[group] = value
        return results

    @staticmethod
    def _emit(
        out: dict[SeriesKey, float],
        name: str,
        group_by: tuple[str, ...],
        values: Mapping[tuple[str, ...], float],
        *,
        extra: Mapping[str, str] | None = None,
    ) -> None:
        for group, value in values.items():
            labels = {label: key for label, key in zip(group_by, group)}
            if extra:
                labels.update(extra)
            out[SeriesKey(name, normalize_labels(labels))] = value

    @staticmethod
    def _ratio(
        numerator: Mapping[tuple[str, ...], float],
        denominator: Mapping[tuple[str, ...], float],
    ) -> dict[tuple[str, ...], float]:
        return {
            group: numerator.get(group, 0.0) / value
            for group, value in denominator.items()
            if value > 0
        }

    # -- rule families -------------------------------------------------

    def _http(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        group = ("service",)
        total = self._aggregate("http_requests_total", group, timestamp, window=30)
        errors = self._aggregate(
            "http_requests_total",
            group,
            timestamp,
            window=30,
            predicate=lambda labels: str(labels.get("code", "")).startswith("5"),
        )
        self._emit(out, "mq:http_rps:rate30s", group, total)
        error_ratio = self._ratio(errors, total)
        self._emit(out, "mq:http_errors:ratio_rate30s", group, error_ratio)
        self._emit(
            out,
            "mq:availability:ratio_rate30s",
            group,
            {key: 1.0 - value for key, value in error_ratio.items()},
        )
        for quantile in (0.50, 0.95, 0.99):
            self._emit(
                out,
                f"mq:http_latency_seconds:p{int(quantile * 100)}",
                group,
                self._quantile(
                    "http_request_duration_seconds", group, timestamp, quantile, 30
                ),
            )
        sums = self._aggregate(
            "http_request_duration_seconds_sum", group, timestamp, window=30
        )
        counts = self._aggregate(
            "http_request_duration_seconds_count", group, timestamp, window=30
        )
        self._emit(out, "mq:http_latency_seconds:mean", group, self._ratio(sums, counts))
        satisfied = self._aggregate(
            "http_request_duration_seconds_bucket",
            group,
            timestamp,
            window=60,
            match={"le": format_le(0.25)},
        )
        tolerating = self._aggregate(
            "http_request_duration_seconds_bucket",
            group,
            timestamp,
            window=60,
            match={"le": format_le(1.0)},
        )
        count_1m = self._aggregate(
            "http_request_duration_seconds_bucket",
            group,
            timestamp,
            window=60,
            match={"le": "+Inf"},
        )
        self._emit(
            out,
            "mq:apdex:ratio_rate1m",
            group,
            {
                key: (satisfied.get(key, 0.0) + tolerating.get(key, 0.0)) / 2 / value
                for key, value in count_1m.items()
                if value > 0
            },
        )
        inflight = self._aggregate("http_requests_in_flight", group, timestamp)
        self._emit(out, "mq:http_inflight", group, inflight)

    def _consumers(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        topic_group = ("service", "topic")
        messages = self._aggregate(
            "consumer_messages_total",
            ("service", "topic", "result"),
            timestamp,
            window=30,
        )
        self._emit(out, "mq:consumer_messages:rate30s", ("service", "topic", "result"), messages)
        for quantile in (0.50, 0.95):
            label = f"p{int(quantile * 100)}"
            self._emit(
                out,
                f"mq:consumer_processing_seconds:{label}",
                topic_group,
                self._quantile(
                    "consumer_processing_seconds", topic_group, timestamp, quantile, 30
                ),
            )
            self._emit(
                out,
                f"mq:consumer_wait_seconds:{label}",
                topic_group,
                self._quantile(
                    "consumer_wait_seconds", topic_group, timestamp, quantile, 30
                ),
            )
        busy = self._aggregate(
            "consumer_busy_seconds_total", topic_group, timestamp, window=60
        )
        self._emit(out, "mq:consumer_busy:ratio_rate1m", topic_group, busy)
        messages_1m = self._aggregate(
            "consumer_messages_total", topic_group, timestamp, window=60
        )
        capacity = self._ratio(messages_1m, busy)
        self._emit(out, "mq:consumer_capacity_messages:rate1m", topic_group, capacity)
        produced = self._aggregate(
            "kafka_topic_partition_current_offset", ("topic",), timestamp, window=60
        )
        rho: dict[tuple[str, ...], float] = {}
        for group, value in capacity.items():
            if value <= 0:
                continue
            topic = group[1]
            if topic in produced:
                rho[group] = produced[topic] / value
        self._emit(out, "mq:consumer_rho:ratio_rate1m", topic_group, rho)
        self._emit(
            out,
            "mq:consumer_evicted:rate1m",
            topic_group,
            self._aggregate(
                "consumer_evicted_messages_total", topic_group, timestamp, window=60
            ),
        )
        self._emit(
            out,
            "mq:consumer_rebalances:increase1m",
            topic_group,
            self._aggregate(
                "consumer_rebalances_total", topic_group, timestamp, window=60
            ),
        )
        self._emit(
            out,
            "mq:consumer_partitions_assigned",
            topic_group,
            self._aggregate("consumer_assigned_partitions", topic_group, timestamp),
        )

    def _broker(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        group = ("consumergroup", "topic")
        lag = self._aggregate("kafka_consumergroup_lag", group, timestamp)
        self._emit(out, "mq:kafka_lag", group, lag)
        produce = self._aggregate(
            "kafka_topic_partition_current_offset", ("topic",), timestamp, window=30
        )
        self._emit(out, "mq:kafka_produce_messages:rate30s", ("topic",), produce)
        consume = self._aggregate(
            "kafka_consumergroup_current_offset", group, timestamp, window=30
        )
        self._emit(out, "mq:kafka_consume_messages:rate30s", group, consume)
        growth: dict[tuple[str, ...], float] = {}
        for key, value in consume.items():
            topic = key[1]
            if topic in produce:
                growth[key] = produce[topic] - value
        self._emit(out, "mq:kafka_lag_growth:rate30s", group, growth)
        lag_seconds: dict[tuple[str, ...], float] = {}
        for key, value in lag.items():
            if key in consume:
                lag_seconds[key] = value / max(consume[key], 0.001)
        self._emit(out, "mq:kafka_lag_seconds:estimate", group, lag_seconds)
        self._emit(
            out,
            "mq:kafka_messages_in:rate30s",
            (),
            self._aggregate(
                "kafka_broker_messagesinpersec_total", (), timestamp, window=30
            ),
        )
        self._emit(
            out,
            "mq:kafka_bytes_in:rate30s",
            (),
            self._aggregate(
                "kafka_broker_bytesinpersec_total", (), timestamp, window=30
            ),
        )
        self._emit(
            out,
            "mq:kafka_bytes_out:rate30s",
            (),
            self._aggregate(
                "kafka_broker_bytesoutpersec_total", (), timestamp, window=30
            ),
        )
        self._emit(
            out,
            "mq:kafka_request_handler_idle:ratio",
            (),
            self._aggregate("kafka_broker_request_handler_idle_ratio", (), timestamp),
        )
        self._emit(
            out,
            "mq:kafka_network_processor_idle:ratio",
            (),
            self._aggregate(
                "kafka_broker_network_processor_idle_ratio", (), timestamp
            ),
        )
        self._emit(
            out,
            "mq:kafka_request_queue_size",
            (),
            self._aggregate("kafka_broker_request_queue_size", (), timestamp),
        )
        self._emit(
            out,
            "mq:kafka_request_time_ms:p99",
            ("request",),
            self._aggregate(
                "kafka_broker_request_time_p99_ms", ("request",), timestamp
            ),
        )
        self._emit(
            out,
            "mq:kafka_log_flush_ms:p99",
            (),
            self._aggregate("kafka_broker_log_flush_p99_ms", (), timestamp),
        )
        self._emit(
            out,
            "mq:producer_send_seconds:p95",
            ("service", "topic"),
            self._quantile(
                "producer_send_seconds", ("service", "topic"), timestamp, 0.95, 30
            ),
        )
        produced_total = self._aggregate(
            "producer_messages_total", ("service", "topic"), timestamp, window=30
        )
        produced_errors = self._aggregate(
            "producer_messages_total",
            ("service", "topic"),
            timestamp,
            window=30,
            match={"result": "error"},
        )
        self._emit(
            out,
            "mq:producer_errors:ratio_rate30s",
            ("service", "topic"),
            self._ratio(produced_errors, produced_total),
        )

    def _storage(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        group = ("service", "db", "op")
        operations = self._aggregate(
            "db_operation_duration_seconds_count", group, timestamp, window=30
        )
        self._emit(out, "mq:db_operations:rate30s", group, operations)
        self._emit(
            out,
            "mq:db_latency_seconds:p95",
            group,
            self._quantile("db_operation_duration_seconds", group, timestamp, 0.95, 30),
        )
        self._emit(
            out,
            "mq:db_pool_wait_seconds:p95",
            ("service", "db"),
            self._quantile(
                "db_pool_acquire_seconds", ("service", "db"), timestamp, 0.95, 30
            ),
        )
        commits = self._aggregate(
            "pg_stat_database_xact_commit", (), timestamp, window=30
        )
        rollbacks = self._aggregate(
            "pg_stat_database_xact_rollback", (), timestamp, window=30
        )
        if commits or rollbacks:
            self._emit(
                out,
                "mq:pg_transactions:rate30s",
                (),
                {(): commits.get((), 0.0) + rollbacks.get((), 0.0)},
            )
        self._emit(
            out,
            "mq:pg_connections",
            ("state",),
            self._aggregate("pg_stat_activity_count", ("state",), timestamp),
        )
        hits = self._aggregate("pg_stat_database_blks_hit", (), timestamp, window=30)
        reads = self._aggregate("pg_stat_database_blks_read", (), timestamp, window=30)
        total = hits.get((), 0.0) + reads.get((), 0.0)
        if total > 0:
            self._emit(out, "mq:pg_buffer_hit:ratio_rate30s", (), {(): hits.get((), 0.0) / total})
        written = self._aggregate(
            "pg_stat_database_tup_inserted", (), timestamp, window=30
        )
        updated = self._aggregate(
            "pg_stat_database_tup_updated", (), timestamp, window=30
        )
        if written or updated:
            self._emit(
                out,
                "mq:pg_rows_written:rate30s",
                (),
                {(): written.get((), 0.0) + updated.get((), 0.0)},
            )

    def _business(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        received = self._aggregate(
            "platform_events_received_total", (), timestamp, window=60
        )
        rejected = self._aggregate(
            "platform_events_rejected_total", (), timestamp, window=60
        )
        filtered = self._aggregate(
            "platform_events_filtered_total", (), timestamp, window=60
        )
        processed = self._aggregate(
            "platform_events_processed_total", ("status",), timestamp, window=60
        )
        self._emit(out, "mq:biz_events_received:rate1m", (), received)
        self._emit(out, "mq:biz_events_rejected:rate1m", (), rejected)
        self._emit(out, "mq:biz_events_processed:rate1m", ("status",), processed)
        accepted = received.get((), 0.0)
        refused = rejected.get((), 0.0)
        if accepted + refused > 0:
            self._emit(
                out,
                "mq:biz_accepted:ratio_rate1m",
                (),
                {(): accepted / (accepted + refused)},
            )
        processed_ok = self._aggregate(
            "platform_events_processed_total",
            ("status",),
            timestamp,
            window=300,
            match={"status": "ok"},
        ).get(("ok",), 0.0)
        received_5m = self._aggregate(
            "platform_events_received_total", (), timestamp, window=300
        )
        filtered_5m = self._aggregate(
            "platform_events_filtered_total", (), timestamp, window=300
        )
        denominator = received_5m.get((), 0.0) - filtered_5m.get((), 0.0)
        if denominator > 0:
            self._emit(
                out,
                "mq:biz_processed:ratio_rate5m",
                (),
                {(): processed_ok / denominator},
            )
        sla = self._aggregate(
            "platform_events_sla_total", ("result",), timestamp, window=60
        )
        met = sla.get(("met",), 0.0)
        breached = sla.get(("breached",), 0.0)
        if met + breached > 0:
            self._emit(out, "mq:biz_sla_met:ratio_rate1m", (), {(): met / (met + breached)})
        self._emit(
            out,
            "mq:biz_events_lost:rate1m",
            ("stage",),
            self._aggregate("platform_events_lost_total", ("stage",), timestamp, window=60),
        )
        self._emit(
            out,
            "mq:biz_events_evicted:rate1m",
            (),
            self._aggregate(
                "consumer_evicted_messages_total", (), timestamp, window=60
            ),
        )
        for quantile in (0.50, 0.95):
            self._emit(
                out,
                f"mq:biz_end_to_end_seconds:p{int(quantile * 100)}",
                (),
                self._quantile(
                    "platform_event_end_to_end_seconds", (), timestamp, quantile, 60
                ),
            )

    def _load(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        total = self._aggregate("k6_http_reqs_total", ("name",), timestamp, window=30)
        self._emit(out, "mq:load_rps:rate30s", ("name",), total)
        rejected = self._aggregate(
            "k6_http_reqs_total",
            ("name",),
            timestamp,
            window=30,
            match={"expected_response": "false"},
        )
        failed = self._ratio(rejected, total)
        self._emit(out, "mq:load_failed:ratio_rate30s", ("name",), failed)
        self._emit(
            out,
            "mq:load_availability:ratio_rate30s",
            ("name",),
            {key: 1.0 - value for key, value in failed.items()},
        )
        self._emit(
            out,
            "mq:load_latency_seconds:p95",
            ("name",),
            self._quantile(
                "k6_http_req_duration_seconds", ("name",), timestamp, 0.95, 30
            ),
        )
        self._emit(
            out,
            "mq:load_dropped_iterations:rate30s",
            (),
            self._aggregate(
                "k6_dropped_iterations_total", (), timestamp, window=30
            ),
        )
        self._emit(
            out,
            "mq:load_vus",
            (),
            self._aggregate("k6_vus", (), timestamp),
        )

    def _slo(self, timestamp: float, out: dict[SeriesKey, float]) -> None:
        violations: list[float] = []
        additions: list[tuple[SeriesKey, float]] = []
        for key, value in list(out.items()):
            if key.name == "mq:http_latency_seconds:p95":
                labels = key.label_dict()
                if labels.get("service") == "ingest":
                    violation = 1.0 if value > 0.5 else 0.0
                    additions.append(
                        (SeriesKey("mq:slo_ingest_latency_violation", ()), violation)
                    )
                    violations.append(violation)
            elif key.name == "mq:availability:ratio_rate30s":
                violation = 1.0 if value < 0.99 else 0.0
                additions.append(
                    (SeriesKey("mq:slo_availability_violation", key.labels), violation)
                )
                violations.append(violation)
            elif key.name == "mq:biz_end_to_end_seconds:p95":
                violation = 1.0 if value > 30.0 else 0.0
                additions.append(
                    (SeriesKey("mq:slo_end_to_end_violation", ()), violation)
                )
                violations.append(violation)
        for key, value in additions:
            out[key] = value
        if violations:
            out[SeriesKey("mq:slo_violation", ())] = max(violations)


def _parse_le(text: str) -> float:
    if text in ("+Inf", "Inf", "inf"):
        return math.inf
    return float(text)


def prometheus_series(
    manager, targets: Mapping[str, Mapping[str, str]] | None = None
) -> list[SeriesSample]:
    """Materialised raw series (histograms expanded) for a finished run."""
    return materialize(collect_samples(manager, targets))


def mq_series(
    manager,
    targets: Mapping[str, Mapping[str, str]] | None = None,
    timestamps: Iterable[float] | None = None,
) -> list[SeriesSample]:
    """The ``mq:*`` recording-rule view of a finished run."""
    raw = RawView(prometheus_series(manager, targets))
    view = MQRules(raw).view(timestamps)
    out: list[SeriesSample] = []
    for key in view.keys():
        for timestamp, value in view.points(key):
            out.append(SeriesSample(timestamp, key.name, value, key.labels))
    out.sort(key=lambda sample: (sample.timestamp, sample.name, sample.labels))
    return out
