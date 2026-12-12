"""Compare a stand run with a simulated run on a common time axis.

Both inputs are long-format datasets (:mod:`mqsim.dataset`).  Series are
matched by metric name plus the labels that define the series (``service``,
``topic``, ``name``, ...); scrape-only labels such as ``namespace`` or
``workload`` are ignored by default.  Points are joined on their
``t_offset_s`` values, so both runs must start at the same load-profile time.

The output is a table of error metrics per series.  :func:`score` turns the
table into one number for the parameter search in :mod:`mqsim.fit`.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from .dataset import LongRecord, read_dataset, series_map

# Labels that identify a series inside a comparison, not scrape metadata.
IDENTITY_LABELS = (
    "service",
    "name",
    "topic",
    "consumergroup",
    "status",
    "result",
    "db",
    "op",
    "request",
    "reason",
    "stage",
)

# The first cross-check agreed for the pilot (see me&dima_discussion.md).
DEFAULT_METRICS = (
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
)

# Metric families with a natural scale; used only in documentation/reporting.
PERCENTILE_METRICS = {
    "mq:load_latency_seconds:p95",
    "mq:http_latency_seconds:p95",
    "mq:biz_end_to_end_seconds:p95",
}


@dataclass(frozen=True)
class SeriesComparison:
    """Error metrics for one matched series."""

    metric: str
    labels: tuple[tuple[str, str], ...]
    points: int
    mae: float
    rmse: float
    bias: float
    max_abs: float
    stand_mean: float
    sim_mean: float


@dataclass(frozen=True)
class ComparisonReport:
    """All matched series plus the ones that only one side has."""

    comparisons: tuple[SeriesComparison, ...]
    unmatched_stand: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = ()
    unmatched_sim: tuple[tuple[str, tuple[tuple[str, str], ...]], ...] = ()


def _identity_labels(
    labels: Mapping[str, str],
    label_keys: Sequence[str],
    aliases: Mapping[str, str],
) -> tuple[tuple[str, str], ...]:
    renamed = {aliases.get(name, name): value for name, value in labels.items()}
    return tuple(
        sorted((name, renamed[name]) for name in label_keys if name in renamed)
    )


def index_by_series(
    records: Iterable[LongRecord],
    label_keys: Sequence[str] = IDENTITY_LABELS,
    aliases: Mapping[str, str] | None = None,
) -> dict[tuple[str, tuple[tuple[str, str], ...]], dict[float, float]]:
    """Index records by ``(metric, identity labels) -> {t_offset_s: value}``."""
    aliases = dict(aliases or {})
    index: dict[tuple[str, tuple[tuple[str, str], ...]], dict[float, float]] = {}
    for record in records:
        identity = _identity_labels(record.label_dict(), label_keys, aliases)
        key = (record.metric, identity)
        index.setdefault(key, {})[round(record.t_offset_s, 6)] = record.value
    return index


def compare_records(
    stand: Iterable[LongRecord],
    sim: Iterable[LongRecord],
    *,
    metrics: Iterable[str] | None = None,
    label_keys: Sequence[str] = IDENTITY_LABELS,
    aliases: Mapping[str, str] | None = None,
) -> ComparisonReport:
    """Join two long-format runs and compute error metrics per series."""
    wanted = None if metrics is None else set(metrics)

    def keep(record: LongRecord) -> bool:
        return wanted is None or record.metric in wanted

    stand_index = index_by_series(
        (record for record in stand if keep(record)), label_keys, aliases
    )
    sim_index = index_by_series(
        (record for record in sim if keep(record)), label_keys, aliases
    )

    comparisons: list[SeriesComparison] = []
    unmatched_stand: list[tuple[str, tuple[tuple[str, str], ...]]] = []
    unmatched_sim: list[tuple[str, tuple[tuple[str, str], ...]]] = []

    for key in sorted(set(stand_index) | set(sim_index)):
        stand_points = stand_index.get(key)
        sim_points = sim_index.get(key)
        if stand_points is None:
            unmatched_sim.append(key)
            continue
        if sim_points is None:
            unmatched_stand.append(key)
            continue
        times = sorted(set(stand_points) & set(sim_points))
        if not times:
            continue
        stand_values = [stand_points[time] for time in times]
        sim_values = [sim_points[time] for time in times]
        differences = [
            predicted - actual
            for actual, predicted in zip(stand_values, sim_values)
        ]
        count = len(differences)
        mae = sum(abs(diff) for diff in differences) / count
        rmse = math.sqrt(sum(diff * diff for diff in differences) / count)
        bias = sum(differences) / count
        comparisons.append(
            SeriesComparison(
                metric=key[0],
                labels=key[1],
                points=count,
                mae=mae,
                rmse=rmse,
                bias=bias,
                max_abs=max(abs(diff) for diff in differences),
                stand_mean=sum(stand_values) / count,
                sim_mean=sum(sim_values) / count,
            )
        )

    return ComparisonReport(
        comparisons=tuple(comparisons),
        unmatched_stand=tuple(unmatched_stand),
        unmatched_sim=tuple(unmatched_sim),
    )


def compare_files(
    stand_path: str | Path,
    sim_path: str | Path,
    *,
    metrics: Iterable[str] | None = None,
    label_keys: Sequence[str] = IDENTITY_LABELS,
    aliases: Mapping[str, str] | None = None,
) -> ComparisonReport:
    """Convenience wrapper: read two datasets and compare them."""
    stand = read_dataset(stand_path, backend="stand")
    sim = read_dataset(sim_path, backend="sim")
    return compare_records(
        stand, sim, metrics=metrics, label_keys=label_keys, aliases=aliases
    )


def score(
    report: ComparisonReport,
    *,
    weights: Mapping[str, float] | None = None,
    floor: float = 1e-6,
) -> float:
    """One weighted, scale-normalised error number (lower is better).

    Each series contributes ``weight * MAE / max(|stand_mean|, floor)`` so that
    rates, latencies and lags are comparable.  Missing series are ignored; the
    fitter should reject candidates that match too few series.
    """
    if not report.comparisons:
        return math.inf
    weights = dict(weights or {})
    total_weight = 0.0
    total_error = 0.0
    for comparison in report.comparisons:
        weight = weights.get(comparison.metric, 1.0)
        if weight <= 0:
            continue
        scale = max(abs(comparison.stand_mean), floor)
        total_error += weight * comparison.mae / scale
        total_weight += weight
    return total_error / total_weight if total_weight > 0 else math.inf


def to_rows(report: ComparisonReport) -> list[dict[str, str]]:
    """Flatten a report into rows for CSV output."""
    rows: list[dict[str, str]] = []
    for comparison in report.comparisons:
        row = {
            "metric": comparison.metric,
            "labels": ",".join(f"{key}={value}" for key, value in comparison.labels),
            "points": str(comparison.points),
            "mae": f"{comparison.mae:.6g}",
            "rmse": f"{comparison.rmse:.6g}",
            "bias": f"{comparison.bias:.6g}",
            "max_abs": f"{comparison.max_abs:.6g}",
            "stand_mean": f"{comparison.stand_mean:.6g}",
            "sim_mean": f"{comparison.sim_mean:.6g}",
        }
        rows.append(row)
    return rows


def write_report_csv(report: ComparisonReport, path: str | Path) -> Path:
    """Write the comparison table as CSV."""
    import csv  # noqa: PLC0415  (only needed when writing)

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    rows = to_rows(report)
    fieldnames = (
        "metric",
        "labels",
        "points",
        "mae",
        "rmse",
        "bias",
        "max_abs",
        "stand_mean",
        "sim_mean",
    )
    with target.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return target


def series_points(
    records: Iterable[LongRecord],
) -> dict[tuple[str, tuple[tuple[str, str], ...]], dict[float, float]]:
    """Expose points for plotting: ``(metric, labels) -> {t: value}``."""
    return {
        key: dict(points) for key, points in series_map(records).items()
    }


def plot_comparison(
    stand: Iterable[LongRecord],
    sim: Iterable[LongRecord],
    report: ComparisonReport,
    directory: str | Path,
    *,
    label_keys: Sequence[str] = IDENTITY_LABELS,
) -> list[Path]:
    """Write one stand-vs-sim overlay PNG per matched series.

    Matplotlib is imported lazily so the core package stays dependency-free.
    """
    import matplotlib  # noqa: PLC0415  (optional dependency)

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: PLC0415

    stand_index = index_by_series(stand, label_keys)
    sim_index = index_by_series(sim, label_keys)
    target = Path(directory)
    target.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for comparison in report.comparisons:
        key = (comparison.metric, comparison.labels)
        stand_points = stand_index.get(key, {})
        sim_points = sim_index.get(key, {})
        figure, axis = plt.subplots(figsize=(9, 4))
        for name, points, style in (
            ("stand", stand_points, "-"),
            ("sim", sim_points, "--"),
        ):
            times = sorted(points)
            axis.plot(times, [points[time] for time in times], style, label=name)
        label_text = ",".join(f"{key}={value}" for key, value in comparison.labels)
        axis.set_title(f"{comparison.metric} {{{label_text or '-'}}}")
        axis.set_xlabel("t_offset_s")
        axis.grid(True, alpha=0.3)
        axis.legend()
        figure.tight_layout()
        safe_labels = "_".join(value for _, value in comparison.labels) or "all"
        safe_metric = comparison.metric.replace(":", "_")
        path = target / f"{safe_metric}__{safe_labels}.png"
        figure.savefig(path)
        plt.close(figure)
        written.append(path)
    return written
