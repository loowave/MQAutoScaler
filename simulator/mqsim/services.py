"""Service-shaped nodes with Prometheus-compatible metrics.

Three node types mirror the services of the reference stand:

``http`` (alias ``service``)
    An HTTP front.  It accepts a bounded number of requests per tick, reports
    request counters and a response-time histogram and, on the outcome of its
    downstream interaction, records the final response code.

``consumer`` (alias ``worker``)
    A message consumer.  It turns ``topic_read`` work into ``consumer_*``
    metrics and records the outcome of its downstream write.

``postgres`` (alias ``database``)
    A storage sink.  It records ``db_operation_duration_seconds`` as the
    service sees it, Postgres exporter counters, and the end-to-end event
    latency carried in ``arrived_at``.

All three share one latency model.  Admission is bounded per tick; processing
time is sampled from an exponential distribution with mean ``service_mean``;
the queueing wait follows the M/M/1 form ``s * k * u / (1 - u)`` where ``u`` is
the previous tick's utilization and ``k`` is ``queue_coefficient``.  A node may
declare ``latency_from`` in configuration, which adds its upstream's response
latency to the local one (the front waits for the broker, the consumer for the
database).

Metric names and labels match the stand's exporter output, so the same
recording rules apply to simulated data.
"""

from __future__ import annotations

import random
from dataclasses import replace
from typing import Iterable, Mapping

from .model import Interaction
from .nodes import CappedNode
from .registry import register_node_type


class ServiceModelNode(CappedNode):
    """Admission-limited service with sampled service times and queueing wait."""

    def __init__(
        self,
        *,
        node_id: str,
        interactions: Iterable[Interaction] = (),
        settings=None,
        observation_retention: float = 60.0,
        capacity_per_tick: int | None = None,
        capacity_per_instance_per_tick: int | None = None,
        cpu_per_message: float = 0.0,
        ram_bytes_per_message: float = 0.0,
        disk_bytes_per_message: float = 0.0,
        base_ms: float = 2.0,
        queue_coefficient: float = 1.0,
        seed: int = 0,
    ) -> None:
        super().__init__(
            node_id=node_id,
            interactions=interactions,
            settings=settings,
            observation_retention=observation_retention,
            capacity_per_tick=capacity_per_tick,
            capacity_per_instance_per_tick=capacity_per_instance_per_tick,
            cpu_per_message=cpu_per_message,
            ram_bytes_per_message=ram_bytes_per_message,
            disk_bytes_per_message=disk_bytes_per_message,
        )
        if base_ms < 0:
            raise ValueError("base_ms must be non-negative")
        if queue_coefficient < 0:
            raise ValueError("queue_coefficient must be non-negative")
        self.service_mean = base_ms / 1000.0
        self.queue_coefficient = float(queue_coefficient)
        self._rng = random.Random(seed)
        self._accepted_previous_tick = 0
        self._accepted_this_tick = 0
        self._last_now: float | None = None

    # -- latency model -------------------------------------------------

    def utilization(self) -> float:
        """Share of the last completed tick's admission capacity in use."""
        capacity = self.capacity_per_tick
        if not capacity:
            return 0.0
        return min(1.0, self._accepted_previous_tick / capacity)

    def queue_wait(self, now: float) -> float:
        """Queueing delay in seconds at the last tick's utilization."""
        usage = min(self.utilization(), 0.999)
        if usage <= 0.0:
            return 0.0
        return (
            self.service_mean
            * self.queue_coefficient
            * usage
            / (1.0 - usage)
        )

    def dependency_latency(self, now: float) -> float:
        """Response latency of the node named by ``latency_from``, if any."""
        getter = getattr(self.upstream, "response_latency", None)
        return getter(now) if getter is not None else 0.0

    def response_latency(self, now: float) -> float:
        """Mean response time seen by clients, including the dependency."""
        return (
            self.service_mean + self.queue_wait(now) + self.dependency_latency(now)
        )

    def sample_latency(self, now: float) -> float:
        """One exponential service-time sample around the current mean."""
        mean = self.response_latency(now)
        return self._rng.expovariate(1.0 / mean) if mean > 0 else 0.0

    def sample_service_time(self) -> float:
        return (
            self._rng.expovariate(1.0 / self.service_mean)
            if self.service_mean > 0
            else 0.0
        )

    def elapsed_tick(self, now: float) -> float | None:
        """Length of the interval since the previous tick, if known."""
        if self._last_now is None:
            return None
        elapsed = now - self._last_now
        return elapsed if elapsed > 0 else None

    # -- tick protocol -------------------------------------------------

    def prepare_tick(self, now: float) -> None:
        self._accepted_previous_tick = self._accepted_this_tick
        self._accepted_this_tick = 0
        super().prepare_tick(now)

    def on_accept(self, delivery, accepted, now: float) -> None:
        super().on_accept(delivery, accepted, now)
        self._accepted_this_tick += accepted.count


@register_node_type("http")
class HttpServiceNode(ServiceModelNode):
    """HTTP front: accepts requests, forwards them, reports the response code.

    The response code is known only when the downstream admission result comes
    back, so ``http_requests_total`` is recorded per outcome: an accepted
    downstream batch yields ``success_code``, a rejected one yields
    ``failure_code`` plus ``platform_events_rejected_total``.  The response-time
    histogram is recorded at receipt from the current latency model, one sample
    per accepted request.
    """

    def __init__(
        self,
        *,
        node_id: str,
        interactions: Iterable[Interaction] = (),
        settings=None,
        observation_retention: float = 60.0,
        capacity_per_tick: int | None = None,
        capacity_per_instance_per_tick: int | None = None,
        cpu_per_message: float = 0.0,
        ram_bytes_per_message: float = 0.0,
        disk_bytes_per_message: float = 0.0,
        base_ms: float = 2.0,
        queue_coefficient: float = 1.0,
        seed: int = 0,
        route: str = "/events",
        method: str = "POST",
        routes: Mapping[str, str] | None = None,
        success_code: int = 202,
        failure_code: int = 503,
        reject_reason: str = "broker",
        downstream_interaction: str | None = None,
    ) -> None:
        super().__init__(
            node_id=node_id,
            interactions=interactions,
            settings=settings,
            observation_retention=observation_retention,
            capacity_per_tick=capacity_per_tick,
            capacity_per_instance_per_tick=capacity_per_instance_per_tick,
            cpu_per_message=cpu_per_message,
            ram_bytes_per_message=ram_bytes_per_message,
            disk_bytes_per_message=disk_bytes_per_message,
            base_ms=base_ms,
            queue_coefficient=queue_coefficient,
            seed=seed,
        )
        if not route:
            raise ValueError("route must be non-empty")
        self.route = route
        self.method = method
        self.route_by_interaction = dict(routes or {})
        self.success_code = str(success_code)
        self.failure_code = str(failure_code)
        self.reject_reason = reject_reason
        self.downstream = self._resolve_downstream(downstream_interaction)

    def _resolve_downstream(self, explicit: str | None) -> str:
        caused = tuple(
            dict.fromkeys(
                caused.interaction.name
                for interaction in self.interactions.values()
                for caused in interaction.caused
            )
        )
        if explicit is not None:
            if explicit not in self.interactions:
                raise ValueError(
                    f"http node {self.id!r} does not send {explicit!r}"
                )
            return explicit
        if not caused:
            raise ValueError(
                f"http node {self.id!r} has no downstream interaction; "
                "set downstream_interaction"
            )
        if len(caused) > 1:
            raise ValueError(
                f"http node {self.id!r} sends several interactions "
                f"{caused}; set downstream_interaction"
            )
        return caused[0]

    def _route_for(self, interaction: str) -> str:
        return self.route_by_interaction.get(interaction, self.route)

    def receive(self, delivery, now: float):
        """Stamp accepted requests as the start of their end-to-end latency.

        The stand measures end-to-end latency from the front's receipt of the
        event to its write in PostgreSQL, so an unstamped delivery is stamped
        here before the caused work inherits it.
        """
        if delivery.arrived_at is None:
            delivery = replace(delivery, arrived_at=now)
        return super().receive(delivery, now)

    def prepare_tick(self, now: float) -> None:
        elapsed = self.elapsed_tick(now)
        if elapsed is not None:
            inflight = (
                self._accepted_previous_tick * self.response_latency(now) / elapsed
            )
            self.record_gauge(now, "http_requests_in_flight", inflight)
        super().prepare_tick(now)
        self._last_now = now

    def on_accept(self, delivery, accepted, now: float) -> None:
        super().on_accept(delivery, accepted, now)
        if accepted.count <= 0:
            return
        route = self._route_for(delivery.interaction)
        latency = self.response_latency(now)
        self.record_observations(
            now,
            "http_request_duration_seconds",
            [self._rng.expovariate(1.0 / latency) if latency > 0 else 0.0
             for _ in range(accepted.count)],
            route=route,
        )

    def on_result(self, task, result, now: float) -> None:
        super().on_result(task, result, now)
        if task.name != self.downstream:
            return
        route = self.route
        if result.accepted > 0:
            self.record_counter(
                now,
                "http_requests_total",
                result.accepted,
                route=route,
                method=self.method,
                code=self.success_code,
            )
            self.record_counter(
                now, "platform_events_received_total", result.accepted
            )
        if result.rejected > 0:
            self.record_counter(
                now,
                "http_requests_total",
                result.rejected,
                route=route,
                method=self.method,
                code=self.failure_code,
            )
            self.record_counter(
                now,
                "platform_events_rejected_total",
                result.rejected,
                reason=self.reject_reason,
            )


@register_node_type("consumer")
class ConsumerNode(ServiceModelNode):
    """Message consumer: processes topic work and writes to a downstream store.

    ``consumer_messages_total`` is recorded when the downstream outcome is
    known, so a message counts as ``ok`` only once its write was accepted.  The
    processing histogram is recorded at receipt from the latency model, which
    already includes the database's response time when ``latency_from`` points
    at it.
    """

    def __init__(
        self,
        *,
        node_id: str,
        interactions: Iterable[Interaction] = (),
        settings=None,
        observation_retention: float = 60.0,
        capacity_per_tick: int | None = None,
        capacity_per_instance_per_tick: int | None = None,
        cpu_per_message: float = 0.0,
        ram_bytes_per_message: float = 0.0,
        disk_bytes_per_message: float = 0.0,
        base_ms: float = 2.0,
        queue_coefficient: float = 1.0,
        seed: int = 0,
        topic: str = "events-raw",
        downstream_interaction: str | None = None,
    ) -> None:
        super().__init__(
            node_id=node_id,
            interactions=interactions,
            settings=settings,
            observation_retention=observation_retention,
            capacity_per_tick=capacity_per_tick,
            capacity_per_instance_per_tick=capacity_per_instance_per_tick,
            cpu_per_message=cpu_per_message,
            ram_bytes_per_message=ram_bytes_per_message,
            disk_bytes_per_message=disk_bytes_per_message,
            base_ms=base_ms,
            queue_coefficient=queue_coefficient,
            seed=seed,
        )
        if not topic:
            raise ValueError("topic must be non-empty")
        self.topic = topic
        self.downstream = downstream_interaction

    def _pool_wait_db(self) -> str | None:
        return getattr(self.upstream, "db_name", None)

    def prepare_tick(self, now: float) -> None:
        super().prepare_tick(now)
        instances = self.settings.instances
        if instances > 0 and self._accepted_previous_tick > 0:
            busy = self._accepted_previous_tick * self.service_mean / instances
            self.record_counter(
                now, "consumer_busy_seconds_total", busy, topic=self.topic
            )
        self.record_gauge(
            now, "consumer_assigned_partitions", float(instances), topic=self.topic
        )

    def on_accept(self, delivery, accepted, now: float) -> None:
        super().on_accept(delivery, accepted, now)
        if accepted.count <= 0:
            return
        latency = self.response_latency(now)
        self.record_observations(
            now,
            "consumer_processing_seconds",
            [self._rng.expovariate(1.0 / latency) if latency > 0 else 0.0
             for _ in range(accepted.count)],
            topic=self.topic,
        )
        db_name = self._pool_wait_db()
        if db_name is not None:
            wait_getter = getattr(self.upstream, "queue_wait", None)
            wait = wait_getter(now) if wait_getter is not None else 0.0
            self.record_observations(
                now,
                "db_pool_acquire_seconds",
                [self._rng.expovariate(1.0 / wait) if wait > 0 else 0.0
                 for _ in range(accepted.count)],
                db=db_name,
            )
        if self.downstream is None:
            self.record_counter(
                now,
                "consumer_messages_total",
                accepted.count,
                topic=self.topic,
                result="ok",
            )

    def on_result(self, task, result, now: float) -> None:
        super().on_result(task, result, now)
        if self.downstream is None or task.name != self.downstream:
            return
        if result.accepted > 0:
            self.record_counter(
                now,
                "consumer_messages_total",
                result.accepted,
                topic=self.topic,
                result="ok",
            )
        if result.rejected > 0:
            self.record_counter(
                now,
                "consumer_messages_total",
                result.rejected,
                topic=self.topic,
                result="error",
            )


@register_node_type("postgres")
class DatabaseNode(ServiceModelNode):
    """Storage sink: writes rows, reports operation latency and end-to-end time."""

    def __init__(
        self,
        *,
        node_id: str,
        interactions: Iterable[Interaction] = (),
        settings=None,
        observation_retention: float = 60.0,
        capacity_per_tick: int | None = None,
        capacity_per_instance_per_tick: int | None = None,
        cpu_per_message: float = 0.0,
        ram_bytes_per_message: float = 0.0,
        disk_bytes_per_message: float = 0.0,
        base_ms: float = 2.0,
        queue_coefficient: float = 1.0,
        seed: int = 0,
        db_name: str = "postgres",
        op: str = "write_result",
        ops: Mapping[str, str] | None = None,
        sla_seconds: float = 30.0,
    ) -> None:
        super().__init__(
            node_id=node_id,
            interactions=interactions,
            settings=settings,
            observation_retention=observation_retention,
            capacity_per_tick=capacity_per_tick,
            capacity_per_instance_per_tick=capacity_per_instance_per_tick,
            cpu_per_message=cpu_per_message,
            ram_bytes_per_message=ram_bytes_per_message,
            disk_bytes_per_message=disk_bytes_per_message,
            base_ms=base_ms,
            queue_coefficient=queue_coefficient,
            seed=seed,
        )
        if not db_name:
            raise ValueError("db_name must be non-empty")
        if not op:
            raise ValueError("op must be non-empty")
        if sla_seconds < 0:
            raise ValueError("sla_seconds must be non-negative")
        self.db_name = db_name
        self.op = op
        self.op_by_interaction = dict(ops or {})
        self.sla_seconds = float(sla_seconds)

    def prepare_tick(self, now: float) -> None:
        elapsed = self.elapsed_tick(now)
        if elapsed is not None:
            active = (
                self._accepted_previous_tick * self.response_latency(now) / elapsed
            )
            self.record_gauge(
                now,
                "pg_stat_activity_count",
                active,
                datname=self.db_name,
                state="active",
            )
        super().prepare_tick(now)
        self._last_now = now

    def on_accept(self, delivery, accepted, now: float) -> None:
        super().on_accept(delivery, accepted, now)
        if accepted.count <= 0:
            return
        op = self.op_by_interaction.get(delivery.interaction, self.op)
        latency = self.response_latency(now)
        self.record_observations(
            now,
            "db_operation_duration_seconds",
            [self._rng.expovariate(1.0 / latency) if latency > 0 else 0.0
             for _ in range(accepted.count)],
            db=self.db_name,
            op=op,
        )
        self.record_counter(
            now,
            "pg_stat_database_xact_commit",
            accepted.count,
            datname=self.db_name,
        )
        self.record_counter(
            now,
            "pg_stat_database_tup_inserted",
            accepted.count,
            datname=self.db_name,
        )
        self.record_counter(
            now,
            "pg_stat_database_blks_hit",
            3 * accepted.count,
            datname=self.db_name,
        )
        self.record_counter(
            now, "platform_events_processed_total", accepted.count, status="ok"
        )
        if delivery.arrived_at is not None:
            elapsed = max(0.0, now - delivery.arrived_at)
            self.record_observations(
                now,
                "platform_event_end_to_end_seconds",
                [elapsed] * accepted.count,
            )
            self.record_counter(
                now,
                "platform_events_sla_total",
                accepted.count,
                result="met" if elapsed <= self.sla_seconds else "breached",
            )


register_node_type("service")(HttpServiceNode)
register_node_type("worker")(ConsumerNode)
register_node_type("database")(DatabaseNode)
