"""In-memory observations with simulated-time retention.

Each node owns an :class:`ObservationStore`.  Records are pruned against the
simulated clock, not wall-clock time.

Only labelled Prometheus-style series are stored: the simulator records the
same raw metric names the stand's services and exporters produce, so the
export path has a single representation to materialise and no parallel
unlabelled history to keep in sync.  Structured logs and end-of-tick resource
usage are kept alongside them.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping

from .resources import ResourceSettings, ResourceUsage
from .timeutil import TIME_EPSILON


@dataclass(frozen=True)
class SeriesSample:
    """One labelled sample, the simulator's equivalent of a Prometheus point.

    ``labels`` is a sorted tuple of pairs so samples stay hashable and a label
    set has exactly one canonical form.  ``value`` semantics depend on the
    metric: cumulative for counters, a level for gauges and a raw observation
    for latency-style histograms (the exporter materialises buckets).
    """

    timestamp: float
    name: str
    value: float
    labels: tuple[tuple[str, str], ...] = ()

    def label_dict(self) -> dict[str, str]:
        return dict(self.labels)


def normalize_labels(labels: Mapping[str, Any]) -> tuple[tuple[str, str], ...]:
    """Return the canonical sorted label tuple for a mapping."""
    return tuple(sorted((str(key), str(value)) for key, value in labels.items()))


@dataclass(frozen=True)
class LogRecord:
    timestamp: float
    level: str
    message: str
    fields: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class UsageSample:
    timestamp: float
    usage: ResourceUsage


@dataclass(frozen=True)
class NodeObservation:
    """Read-only-ish snapshot returned by a node's observation interface."""

    node_id: str
    timestamp: float
    metrics: Mapping[str, float]
    logs: tuple[LogRecord, ...]
    usage: ResourceUsage
    utilization: Mapping[str, float]


class ObservationStore:
    """Bounded history of labelled series, structured logs and resource usage."""

    def __init__(self, retention: float = 60.0) -> None:
        if retention <= 0:
            raise ValueError("retention must be positive simulated seconds")
        self.retention = float(retention)
        self._now = 0.0
        self._logs: list[LogRecord] = []
        self._usage: list[UsageSample] = []
        self._series: list[SeriesSample] = []
        # Series pruning is deferred to once per simulated timestamp: latency
        # observations arrive per message and rebuilding the list for each one
        # would dominate a run.
        self._series_pruned_at = float("-inf")

    # -- recording -----------------------------------------------------

    def record_series(
        self,
        now: float,
        name: str,
        value: float,
        labels: Mapping[str, Any] | tuple[tuple[str, str], ...] | None = None,
    ) -> None:
        """Append one labelled sample (Prometheus-style series point)."""
        self.record_series_many(now, name, [value], labels=labels)

    def record_series_many(
        self,
        now: float,
        name: str,
        values: Iterable[float],
        labels: Mapping[str, Any] | tuple[tuple[str, str], ...] | None = None,
    ) -> None:
        """Append several samples that share a timestamp and label set."""
        self._advance(now)
        if labels is None:
            normalized: tuple[tuple[str, str], ...] = ()
        elif isinstance(labels, Mapping):
            normalized = normalize_labels(labels)
        else:
            normalized = tuple(labels)
        for value in values:
            self._series.append(SeriesSample(now, name, float(value), normalized))
        self._prune_series()

    def log(self, now: float, message: str, *, level: str = "info", **fields: Any) -> None:
        self._advance(now)
        self._logs.append(LogRecord(now, level, message, dict(fields)))
        self._prune()

    def record_usage(self, now: float, usage: ResourceUsage) -> None:
        self._advance(now)
        self._usage.append(UsageSample(now, usage.copy()))
        self._prune()

    # -- retention -----------------------------------------------------

    def prune(self, now: float | None = None) -> None:
        """Drop records older than ``retention`` seconds before ``now``."""
        if now is not None:
            if now < self._now - TIME_EPSILON:
                raise ValueError("observation clock cannot move backwards")
            self._now = now
        self._prune()
        self._prune_series()

    def _advance(self, now: float) -> None:
        if now < self._now - TIME_EPSILON:
            raise ValueError("observation clock cannot move backwards")
        self._now = max(self._now, now)

    def _prune(self) -> None:
        cutoff = self._now - self.retention
        self._logs = [r for r in self._logs if r.timestamp >= cutoff - TIME_EPSILON]
        self._usage = [s for s in self._usage if s.timestamp >= cutoff - TIME_EPSILON]

    def _prune_series(self) -> None:
        if self._now <= self._series_pruned_at + TIME_EPSILON:
            return
        self._series_pruned_at = self._now
        cutoff = self._now - self.retention
        self._series = [
            s for s in self._series if s.timestamp >= cutoff - TIME_EPSILON
        ]

    @property
    def now(self) -> float:
        """Latest simulated timestamp observed by this store."""
        return self._now

    # -- read interface ------------------------------------------------

    def series_samples(
        self,
        name: str | None = None,
        *,
        since: float | None = None,
    ) -> tuple[SeriesSample, ...]:
        return tuple(
            sample
            for sample in self._series
            if (name is None or sample.name == name)
            and (since is None or sample.timestamp >= since - TIME_EPSILON)
        )

    def latest_series(self) -> dict[str, float]:
        """Latest value per ``(name, labels)`` key, flattened for inspection."""
        latest: dict[str, float] = {}
        for sample in self._series:
            key = sample.name
            if sample.labels:
                key += "{" + ",".join(f"{k}={v}" for k, v in sample.labels) + "}"
            latest[key] = sample.value
        return latest

    def logs(
        self, *, since: float | None = None, level: str | None = None
    ) -> tuple[LogRecord, ...]:
        return tuple(
            record
            for record in self._logs
            if (since is None or record.timestamp >= since - TIME_EPSILON)
            and (level is None or record.level == level)
        )

    def usage_samples(self) -> tuple[UsageSample, ...]:
        return tuple(self._usage)

    def latest_usage(self) -> ResourceUsage:
        return self._usage[-1].usage.copy() if self._usage else ResourceUsage()

    def snapshot(
        self, node_id: str, settings: ResourceSettings | None = None
    ) -> NodeObservation:
        usage = self.latest_usage()
        return NodeObservation(
            node_id=node_id,
            timestamp=self._now,
            metrics=self.latest_series(),
            logs=self.logs(),
            usage=usage,
            utilization=usage.utilization(settings) if settings is not None else {},
        )
