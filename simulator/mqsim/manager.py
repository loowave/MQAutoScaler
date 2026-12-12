"""The experiment manager: owns the simulation clock and the tick protocol."""

from __future__ import annotations

from typing import Mapping

from .delivery import AdmissionResult
from .node import Node
from .observations import NodeObservation, SeriesSample, UsageSample
from .proxy import Proxy
from .timeutil import TIME_EPSILON


class ExperimentManager:
    """Advances a fixed-step clock over registered nodes.

    Each tick:

    1. ``start_tick(now)`` is called on every node in registration order.
       A node returning from that call is the readiness acknowledgment.
    2. Only after every node returned, ``proxy.deliver(now)`` orders the tick's
       attempts, calls ``receive()`` on receivers and relays the results.
    3. Series samples recorded during the tick are appended to
       ``manager.series``, end-of-tick usage is snapshotted and observations
       are pruned against simulated time; then the clock advances.

    ``manager.series`` is the experiment-wide history for now: it keeps every
    sample for the whole run, independent of per-node observation retention.
    This makes it suitable for after-the-fact Prometheus materialisation.

    ``now`` is computed as ``start + step * tick`` so repeated addition does not
    accumulate floating-point drift.
    """

    def __init__(
        self,
        *,
        tick: float = 1.0,
        start: float = 0.0,
        proxy: Proxy | None = None,
    ) -> None:
        if tick <= 0:
            raise ValueError("tick must be positive")
        self.tick = float(tick)
        self.start = float(start)
        self.proxy = proxy if proxy is not None else Proxy()
        self._nodes: dict[str, Node] = {}
        self._step = 0
        # node id -> end-of-tick resource usage snapshots (unpruned).
        self.usage: dict[str, list[UsageSample]] = {}
        # node id -> labelled Prometheus-style series samples (unpruned).
        self.series: dict[str, list[SeriesSample]] = {}
        self._series_cursors: dict[str, float | None] = {}

    @property
    def now(self) -> float:
        return self.start + self._step * self.tick

    @property
    def tick_times(self) -> tuple[float, ...]:
        """Timestamps of every tick executed so far."""
        return tuple(self.start + index * self.tick for index in range(self._step))

    @property
    def nodes(self) -> Mapping[str, Node]:
        return dict(self._nodes)

    def add_node(self, node: Node) -> Node:
        if node.id in self._nodes:
            raise ValueError(f"duplicate node id {node.id!r}")
        self._nodes[node.id] = node
        self.usage.setdefault(node.id, [])
        self.series.setdefault(node.id, [])
        self._series_cursors.setdefault(node.id, None)
        return node

    def node(self, node_id: str) -> Node:
        return self._nodes[node_id]

    def tick_once(self) -> list[AdmissionResult]:
        """Run one start -> deliver -> observe -> advance cycle."""
        now = self.now
        ready: set[str] = set()
        for node_id, node in self._nodes.items():
            node.start_tick(now, self.proxy)
            ready.add(node_id)
        if len(ready) != len(self._nodes):
            raise RuntimeError("delivery requested before every node acknowledged readiness")

        results = self.proxy.deliver(self._nodes, now)

        self._collect_series(now)

        for node in self._nodes.values():
            node.observations.record_usage(now, node.usage)
            self.usage.setdefault(node.id, []).append(
                UsageSample(now, node.usage.copy())
            )
            node.observations.prune(now)

        self._step += 1
        return results

    def run(self, ticks: int) -> None:
        if ticks < 0:
            raise ValueError("ticks must be non-negative")
        for _ in range(ticks):
            self.tick_once()

    def run_until(self, until: float) -> None:
        """Tick while the clock is still before ``until`` (exclusive)."""
        while self.now < until - TIME_EPSILON:
            self.tick_once()

    def observe(self) -> dict[str, NodeObservation]:
        """Collect the current observation snapshot from every node."""
        return {node_id: node.observe() for node_id, node in self._nodes.items()}

    def usage_samples(self, node_id: str) -> tuple[UsageSample, ...]:
        """All stored end-of-tick resource usage snapshots for one node."""
        return tuple(self.usage.get(node_id, ()))

    def series_samples(
        self, node_id: str, name: str | None = None
    ) -> tuple[SeriesSample, ...]:
        """All stored labelled samples of one node, optionally one metric name."""
        return tuple(
            sample
            for sample in self.series.get(node_id, ())
            if name is None or sample.name == name
        )

    def _collect_series(self, now: float) -> None:
        """Move series recorded during this tick from nodes into manager state."""
        for node_id, node in self._nodes.items():
            cursor = self._series_cursors.get(node_id)
            samples = node.observations.series_samples(since=cursor)
            if cursor is not None:
                # ``since`` is inclusive; only take samples recorded after the
                # previous collection point.
                samples = tuple(
                    sample
                    for sample in samples
                    if sample.timestamp > cursor + TIME_EPSILON
                )
            self.series.setdefault(node_id, []).extend(samples)
            self._series_cursors[node_id] = now
