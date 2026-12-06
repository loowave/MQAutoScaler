"""Traffic producers: nodes that only generate traffic toward system inputs."""

from __future__ import annotations

import math
from dataclasses import dataclass

from .model import Interaction, RetryPolicy, SendingProfile, TrafficSpec
from .node import Node
from .profile import ProfileColumn, TickProfile
from .timeutil import TIME_EPSILON


@dataclass(frozen=True)
class ProducerTarget:
    """One system input: a node id and the interaction to deliver there."""

    node: str
    interaction: str

    def __post_init__(self) -> None:
        if not self.node:
            raise ValueError("producer target node must be non-empty")
        if not self.interaction:
            raise ValueError("producer target interaction must be non-empty")


class TrafficProducer(Node):
    """Generates a constant message rate and sends it to configured inputs.

    Volume is accumulated over elapsed simulated time, so the total generated
    by a given timestamp is independent of tick size.  Messages are split into
    attempts of at most ``batch_size`` and broadcast to every target.  The
    producer has no incoming interactions, but it uses ordinary node tasks and
    the proxy, so rejected traffic follows the same retry policy as other flows.
    """

    def __init__(
        self,
        *,
        node_id: str,
        targets: tuple[ProducerTarget, ...] | list[ProducerTarget],
        rate: float,
        batch_size: int = 1,
        bytes_per_message: int = 64,
        start: float = 0.0,
        stop: float | None = None,
        retry: RetryPolicy | None = None,
        observation_retention: float = 60.0,
    ) -> None:
        if not targets:
            raise ValueError("a traffic producer needs at least one target")
        if rate < 0:
            raise ValueError("producer rate must be non-negative")
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1")
        if stop is not None and stop < start:
            raise ValueError("producer stop cannot be before start")

        self.targets = tuple(targets)
        unique_interactions = tuple(
            dict.fromkeys(target.interaction for target in self.targets)
        )
        super().__init__(
            node_id,
            [Interaction(name) for name in unique_interactions],
            observation_retention=observation_retention,
        )
        self.rate = float(rate)
        self.batch_size = int(batch_size)
        self.bytes_per_message = int(bytes_per_message)
        self.start = float(start)
        self.stop = None if stop is None else float(stop)
        self.profile = SendingProfile(
            bytes_per_message=self.bytes_per_message, retry=retry
        )
        self._last_now = self.start
        self._accumulator = 0.0
        # Cumulative generated volume, kept for inspection and tests.  The
        # exported workload metrics (``k6_*``) are the dataset source of truth.
        self.generated = 0
        # Targets are resolved by the configuration builder so the generator can
        # report client-side latency from the receiving node's model.
        self.receiver_nodes: dict[str, Node] = {}

    def prepare_tick(self, now: float) -> None:
        if self.rate <= 0 or now <= self._last_now + TIME_EPSILON:
            return
        window_end = now if self.stop is None else min(now, self.stop)
        if window_end <= self._last_now + TIME_EPSILON:
            return

        elapsed = window_end - self._last_now
        self._last_now = window_end
        self._accumulator += self.rate * elapsed
        generated = int(math.floor(self._accumulator + TIME_EPSILON))
        if generated <= 0:
            return
        self._accumulator -= generated

        self.generated += generated
        for target in self.targets:
            remaining = generated
            while remaining > 0:
                chunk = min(remaining, self.batch_size)
                self.schedule(
                    target.interaction,
                    now,
                    [TrafficSpec(target.node, chunk, self.profile)],
                )
                remaining -= chunk

    def receiver_name(self, attempt) -> str:
        """The k6 scenario label for one attempt (``name`` in the stand)."""
        return attempt.interaction

    def handle_admission_result(self, result, now: float) -> None:
        """Report the client-side view of every attempt as k6 would.

        The stand's load generator is k6 in both producer flavours, so the same
        ``k6_http_reqs_total`` / ``k6_http_req_duration_seconds`` series are
        recorded regardless of whether the workload comes from a rate or a
        profile.  ``name`` labels the scenario and collides with the keyword
        parameter of ``record_counter``, so counters use the mapping form.
        """
        attempt = result.attempt
        name = self.receiver_name(attempt)
        self._record_counter(
            now,
            "k6_http_reqs_total",
            attempt.batch.count,
            {
                "name": name,
                "expected_response": "true" if result.rejected == 0 else "false",
            },
        )
        receiver = self.receiver_nodes.get(attempt.receiver)
        sampler = getattr(receiver, "sample_latency", None)
        if sampler is not None:
            self.observations.record_series_many(
                now,
                "k6_http_req_duration_seconds",
                [sampler(now) for _ in range(attempt.batch.count)],
                {"name": name},
            )
        super().handle_admission_result(result, now)


class ProfileProducer(TrafficProducer):
    """Open-loop generator driven by a per-tick profile matrix.

    Row ``i`` is the workload for the simulator tick whose time is
    ``start + i * tick``, so the file's first row is sent at the run's first
    tick.  Every request in a row is scheduled regardless of earlier responses.
    Messages are never retried: a rejected request is a failed client request,
    which is what the stand's open-loop k6 generator reports.
    """

    def __init__(
        self,
        *,
        node_id: str,
        workload: TickProfile,
        tick: float,
        batch_size: int = 1,
        bytes_per_message: int = 64,
        start: float = 0.0,
        observation_retention: float = 60.0,
    ) -> None:
        if tick <= 0:
            raise ValueError("profile tick must be positive")
        if workload.ticks < 1:
            raise ValueError("profile has no rows")
        targets = tuple(
            ProducerTarget(column.node, column.interaction)
            for column in workload.columns
        )
        keys = [(column.node, column.interaction) for column in workload.columns]
        if len(set(keys)) != len(keys):
            raise ValueError(
                "profile columns must target distinct (node, interaction) pairs"
            )
        super().__init__(
            node_id=node_id,
            targets=targets,
            rate=0.0,
            batch_size=batch_size,
            bytes_per_message=bytes_per_message,
            start=start,
            stop=start + workload.ticks * tick,
            retry=None,
            observation_retention=observation_retention,
        )
        self.workload = workload
        self.tick = float(tick)
        self._next_row = 0
        self._column_names = {
            (column.node, column.interaction): column.name
            for column in workload.columns
        }

    def prepare_tick(self, now: float) -> None:
        # Explicit zero keeps the series present, like the stand's k6 export.
        self.record_counter(now, "k6_dropped_iterations_total", 0.0)
        index = int(round((now - self.start) / self.tick))
        if index < 0:
            return
        last_row = min(index, self.workload.ticks - 1)
        if last_row < self._next_row:
            return
        last_row_counts: tuple[int, ...] | None = None
        generated = 0
        for row_index in range(self._next_row, last_row + 1):
            row = self.workload.counts(row_index)
            last_row_counts = row
            for column, count in zip(self.workload.columns, row):
                if count <= 0:
                    continue
                generated += count
                remaining = count
                while remaining > 0:
                    chunk = min(remaining, self.batch_size)
                    self.schedule(
                        column.interaction,
                        now,
                        [TrafficSpec(column.node, chunk, self.profile)],
                    )
                    remaining -= chunk
        self._next_row = last_row + 1
        self.generated += generated
        if last_row_counts is not None:
            self.record_gauge(
                now, "k6_vus", self._estimate_vus(now, last_row_counts)
            )

    def _estimate_vus(self, now: float, counts: tuple[int, ...]) -> float:
        """Outstanding requests implied by this tick's load and receiver latency."""
        vus = 0.0
        for column, count in zip(self.workload.columns, counts):
            if count <= 0:
                continue
            receiver = self.receiver_nodes.get(column.node)
            getter = getattr(receiver, "response_latency", None)
            if getter is not None:
                vus += count * getter(now) / self.tick
        return vus

    def receiver_name(self, attempt) -> str:
        return self._column_names.get(
            (attempt.receiver, attempt.interaction), attempt.interaction
        )
