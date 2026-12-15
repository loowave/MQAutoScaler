"""Optional per-run dashboard drawn from a finished run's observations.

This module is imported lazily: the core simulator has no plotting dependency.
The dashboard assumes the reference event-platform topology (a Kafka broker
named ``kafka``, a database named ``postgres``), but missing nodes or series are
simply left blank so it can still render a partial view.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Callable, Mapping, Sequence

from .timeutil import TIME_EPSILON

if TYPE_CHECKING:  # pragma: no cover
    from .run import Run

RATE_WINDOW = 30.0

SURFACE = "#ffffff"
INK = "#191919"
MUTED = "#666666"
GRID = "#e7e7e7"
AXIS = "#c2c2c2"
LOAD_BG = "#f7f9fc"
DRAIN_BG = "#f1f1f1"

BLUE = "#257de0"
ORANGE = "#f47230"
AQUA = "#00b894"
YELLOW = "#f2a600"
MAGENTA = "#ee7fac"
GREEN = "#008a17"
VIOLET = "#6a4ce2"


def _latest_by_labels(
    samples, name: str, timestamp: float
) -> dict[tuple[tuple[str, str], ...], float]:
    latest: dict[tuple[tuple[str, str], ...], float] = {}
    for sample in samples:
        if sample.name == name and sample.timestamp <= timestamp + TIME_EPSILON:
            latest[sample.labels] = sample.value
    return latest


def _counter_total(manager, name: str, timestamp: float) -> float:
    total = 0.0
    for samples in manager.series.values():
        total += sum(_latest_by_labels(samples, name, timestamp).values())
    return total


def _gauge(manager, node_id: str, name: str, timestamp: float) -> float:
    latest = _latest_by_labels(manager.series.get(node_id, ()), name, timestamp)
    return sum(latest.values())


def _usage_counter(manager, node_id: str, timestamp: float) -> float:
    value = 0.0
    for sample in manager.usage_samples(node_id):
        if sample.timestamp <= timestamp + TIME_EPSILON:
            value = float(sample.usage.messages)
        else:
            break
    return value


def _rate(
    read: Callable[[float], float], timestamp: float, start: float
) -> float:
    current = read(timestamp)
    if timestamp <= start:
        return 0.0
    previous = (
        read(timestamp - RATE_WINDOW)
        if timestamp - RATE_WINDOW >= start
        else 0.0
    )
    return (current - previous) / RATE_WINDOW


def _canonical_series(run: Run) -> dict[str, list[tuple[float, float]]]:
    """Derive client-side throughput and broker backlog series for the run."""
    manager = run.manager
    start = manager.start
    timestamps = list(manager.tick_times)

    def accepted(timestamp: float) -> float:
        return _counter_total(
            manager, "kafka_topic_partition_current_offset", timestamp
        )

    sent: list[tuple[float, float]] = []
    accepted_rps: list[tuple[float, float]] = []
    written_rps: list[tuple[float, float]] = []
    backlog: list[tuple[float, float]] = []
    for timestamp in timestamps:
        sent.append(
            (
                timestamp,
                _rate(
                    lambda t: _counter_total(manager, "k6_http_reqs_total", t),
                    timestamp,
                    start,
                ),
            )
        )
        accepted_rps.append(
            (timestamp, _rate(accepted, timestamp, start))
        )
        written_rps.append(
            (
                timestamp,
                _rate(
                    lambda t: _usage_counter(manager, "postgres", t),
                    timestamp,
                    start,
                ),
            )
        )
        previous_accepted = (
            accepted(timestamp - manager.tick) if timestamp > start else 0.0
        )
        value = _gauge(
            manager, "kafka", "kafka_consumergroup_lag", timestamp
        ) + (accepted(timestamp) - previous_accepted)
        backlog.append((timestamp, value))
    return {
        "sent_rps": sent,
        "accepted_rps": accepted_rps,
        "written_rps": written_rps,
        "queue_backlog": backlog,
    }


def _mq(samples, name: str, *, aggregate: str = "sum") -> list[tuple[float, float]]:
    grouped: dict[float, list[float]] = {}
    for sample in samples:
        if sample.name == name:
            grouped.setdefault(sample.timestamp, []).append(sample.value)
    rows = []
    for timestamp, values in sorted(grouped.items()):
        value = sum(values) if aggregate == "sum" else sum(values) / len(values)
        rows.append((timestamp, value))
    return rows


def _utilization(run: Run, node_id: str, resource: str) -> list[tuple[float, float]]:
    if node_id not in run.nodes:
        return []
    settings = run.node(node_id).settings
    rows = []
    for sample in run.manager.usage_samples(node_id):
        utilization = sample.usage.utilization(settings)
        rows.append((sample.timestamp, utilization.get(resource, 0.0)))
    return rows


def _style(axis, *, percent: bool = False) -> None:
    from matplotlib.ticker import PercentFormatter

    axis.set_facecolor(SURFACE)
    axis.grid(True, color=GRID, linewidth=0.8)
    axis.set_axisbelow(True)
    axis.spines["top"].set_visible(False)
    axis.spines["right"].set_visible(False)
    for side in ("left", "bottom"):
        axis.spines[side].set_color(AXIS)
    axis.tick_params(colors=MUTED, labelsize=8)
    axis.title.set_color(INK)
    axis.title.set_fontsize(10)
    axis.set_xlabel("simulated time (s)", color=MUTED, fontsize=8)
    if percent:
        axis.yaxis.set_major_formatter(PercentFormatter(1.0))


def _shade(axis, start: float, load_end: float, end: float) -> None:
    axis.axvspan(start, load_end, color=LOAD_BG, zorder=0)
    if end > load_end:
        axis.axvspan(load_end, end, color=DRAIN_BG, zorder=0)
    axis.axvline(load_end, color=AXIS, linewidth=1, linestyle="--", zorder=1)


def _line(
    axis,
    series: Sequence[tuple[float, float]],
    color: str,
    label: str,
    *,
    linestyle: str = "-",
) -> None:
    if not series:
        return
    xs, ys = zip(*series)
    axis.plot(
        xs,
        ys,
        color=color,
        linewidth=2,
        label=label,
        linestyle=linestyle,
        solid_joinstyle="round",
    )


def _legend(axis, location: str = "upper left") -> None:
    handles, labels = axis.get_legend_handles_labels()
    if not handles:
        return
    legend = axis.legend(
        handles,
        labels,
        loc=location,
        frameon=False,
        fontsize=8,
        handlelength=1.6,
        borderaxespad=0.4,
    )
    for text in legend.get_texts():
        text.set_color(INK)


def _load_window(run: Run) -> tuple[float, float]:
    """Return ``(load_end, duration)`` in simulated seconds from start."""
    manager = run.manager
    start = manager.start
    load_end = start
    duration = start
    for producer in run.producers.values():
        workload = getattr(producer, "workload", None)
        if workload is not None:
            active = [
                index + 1
                for index, row in enumerate(workload.rows)
                if any(count > 0 for count in row)
            ]
            last = max(active, default=0)
            load_end = max(load_end, producer.start + last * producer.tick)
            duration = max(
                duration, producer.start + workload.ticks * producer.tick
            )
        elif getattr(producer, "stop", None) is not None:
            load_end = max(load_end, float(producer.stop))
            duration = max(duration, float(producer.stop))
    if load_end <= start and manager.tick_times:
        load_end = manager.tick_times[-1] + manager.tick
        duration = load_end
    return load_end, max(duration, load_end)


def _metric_stats(
    backlog: Sequence[tuple[float, float]], load_end: float
) -> Mapping[str, float | None]:
    peak = max((value for _, value in backlog), default=0.0)
    final = backlog[-1][1] if backlog else 0.0
    first_zero = None
    for timestamp, value in backlog:
        if timestamp >= load_end and value <= 1e-6:
            first_zero = timestamp
            break
    return {
        "peak_backlog": peak,
        "final_backlog": final,
        "first_zero": first_zero,
    }


def draw_dashboard(
    run: Run,
    output: str | Path,
    *,
    title: str | None = None,
) -> Path:
    """Render a six-panel PNG dashboard for a finished run."""
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError as exc:  # pragma: no cover - optional dependency
        raise RuntimeError(
            "drawing a dashboard requires matplotlib; install the dev "
            "dependency group or run without --dashboard"
        ) from exc

    target = Path(output)
    manager = run.manager
    start = manager.start
    end = manager.now
    load_end, duration = _load_window(run)
    drain = max(0.0, end - load_end)
    ticks = run.ticks_executed
    canonical = _canonical_series(run)
    backlog = canonical["queue_backlog"]
    mq = run.series("mq")
    produce = _mq(mq, "mq:kafka_produce_messages:rate30s")
    consume = _mq(mq, "mq:kafka_consume_messages:rate30s")
    idle = _mq(mq, "mq:kafka_request_handler_idle:ratio", aggregate="mean")
    wait = _mq(mq, "mq:consumer_wait_seconds:p95", aggregate="mean")
    send = _mq(mq, "mq:producer_send_seconds:p95", aggregate="mean")
    stats = _metric_stats(backlog, load_end)

    figure, axes = plt.subplots(3, 2, figsize=(15, 10), facecolor=SURFACE)
    figure.subplots_adjust(top=0.90, hspace=0.42, wspace=0.18)

    axis = axes[0][0]
    _style(axis)
    _line(axis, canonical["sent_rps"], BLUE, "sent (offered)", linestyle="--")
    _line(axis, canonical["accepted_rps"], ORANGE, "accepted by Kafka")
    _line(axis, canonical["written_rps"], AQUA, "written to PostgreSQL")
    axis.set_title("Throughput")
    axis.set_ylabel("events / s", color=MUTED, fontsize=8)
    axis.set_ylim(bottom=0)
    _legend(axis)

    axis = axes[0][1]
    _style(axis)
    if backlog:
        xs, ys = zip(*backlog)
        axis.fill_between(xs, ys, color=VIOLET, alpha=0.14, linewidth=0)
        axis.plot(xs, ys, color=VIOLET, linewidth=2, label="backlog")
    axis.set_title("Kafka backlog")
    axis.set_ylabel("messages", color=MUTED, fontsize=8)
    axis.axhline(0, color=AXIS, linewidth=1)
    axis.set_ylim(bottom=0)
    _legend(axis)

    axis = axes[1][0]
    _style(axis)
    _line(axis, produce, BLUE, "produce", linestyle="--")
    _line(axis, consume, ORANGE, "consume")
    axis.set_title("Kafka produce vs consume (30 s rate)")
    axis.set_ylabel("events / s", color=MUTED, fontsize=8)
    axis.set_ylim(bottom=0)
    _legend(axis)

    axis = axes[1][1]
    _style(axis, percent=True)
    _line(axis, idle, YELLOW, "request-handler idle")
    axis.set_title("Kafka request-handler idle ratio")
    axis.set_ylim(0, 1.02)
    _legend(axis)

    axis = axes[2][0]
    _style(axis)
    _line(axis, wait, MAGENTA, "consumer wait p95")
    _line(axis, send, GREEN, "producer send p95")
    axis.set_title("p95 latency")
    axis.set_ylabel("seconds", color=MUTED, fontsize=8)
    axis.set_ylim(bottom=0)
    _legend(axis)

    axis = axes[2][1]
    _style(axis, percent=True)
    _line(axis, _utilization(run, "kafka", "cpu"), BLUE, "kafka cpu")
    _line(axis, _utilization(run, "backend", "cpu"), ORANGE, "backend cpu")
    _line(axis, _utilization(run, "consumer", "cpu"), AQUA, "consumer cpu")
    axis.axhline(1.0, color=AXIS, linewidth=1, linestyle=":")
    axis.set_title("CPU utilization (100% = capacity)")
    axis.set_ylim(bottom=0)
    _legend(axis, "upper left")

    for row in axes:
        for axis in row:
            _shade(axis, start, load_end, end)
            axis.set_xlim(start, end)
            axis.margins(x=0)

    figure.suptitle(
        title if title is not None else run.run_id,
        color=INK,
        fontsize=16,
        fontweight="bold",
        y=0.975,
    )
    drained = (
        f"  ·  queue drained at {stats['first_zero']:g} s"
        if stats["first_zero"] is not None
        else ""
    )
    if abs(load_end - duration) < 1e-9:
        load_text = f"{duration:g} s load"
    else:
        load_text = f"{load_end - start:g} s load (profile {duration:g} s)"
    figure.text(
        0.5,
        0.935,
        (
            f"{load_text} + {drain:g} s drain  ·  "
            f"{ticks} ticks  ·  peak backlog {stats['peak_backlog']:,.0f}  ·  "
            f"final {stats['final_backlog']:,.0f}{drained}"
        ),
        ha="center",
        color=MUTED,
        fontsize=9,
    )

    target.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(target, dpi=140, facecolor=SURFACE)
    plt.close(figure)
    return target
