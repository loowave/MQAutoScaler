"""Built-in node implementations.

``CappedNode`` is a generic service-style node with a per-tick admission limit.
``QueueNode`` (registered as ``kafka``) adds a backlog: it accepts writes,
accumulates them, and drains at a bounded read rate toward downstream consumers.
"""

from __future__ import annotations

import random
from collections import deque

from .model import TrafficSpec
from .node import Node
from .registry import register_node_type
from .timeutil import TIME_EPSILON


def _resolve_capacity(
    instances: int,
    absolute: int | None,
    per_instance: int | None,
    label: str,
) -> int | None:
    if absolute is not None and per_instance is not None:
        raise ValueError(
            f"set either {label}_per_tick or {label}_per_instance_per_tick, not both"
        )
    value = per_instance * instances if per_instance is not None else absolute
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{label}_per_tick must be a non-negative integer")
    return value


def _cost(value: float, label: str) -> float:
    if value < 0:
        raise ValueError(f"{label} must be non-negative")
    return float(value)


@register_node_type("dummy")
class CappedNode(Node):
    """A dummy node with an optional per-tick admission capacity.

    Capacity can be an absolute number of messages per tick
    (``capacity_per_tick``) or scale with the configured instance count
    (``capacity_per_instance_per_tick``).  An omitted capacity means the node
    accepts everything.

    Traffic drives virtual resource usage through optional per-message costs:
    ``cpu_per_message`` and ``ram_bytes_per_message`` are per-tick costs,
    ``disk_bytes_per_message`` accumulates over the run, and network usage is
    the accepted bytes per tick.  Per-instance usage is divided by the instance
    count.  No concrete resource formula is imposed on custom nodes.
    """

    def __init__(
        self,
        *,
        node_id: str,
        interactions=(),
        settings=None,
        observation_retention: float = 60.0,
        capacity_per_tick: int | None = None,
        capacity_per_instance_per_tick: int | None = None,
        cpu_per_message: float = 0.0,
        ram_bytes_per_message: float = 0.0,
        disk_bytes_per_message: float = 0.0,
    ) -> None:
        super().__init__(
            node_id,
            interactions,
            settings=settings,
            observation_retention=observation_retention,
        )
        self.capacity_per_tick = _resolve_capacity(
            self.settings.instances,
            capacity_per_tick,
            capacity_per_instance_per_tick,
            "capacity",
        )
        self.cpu_per_message = _cost(cpu_per_message, "cpu_per_message")
        self.ram_bytes_per_message = _cost(
            ram_bytes_per_message, "ram_bytes_per_message"
        )
        self.disk_bytes_per_message = _cost(
            disk_bytes_per_message, "disk_bytes_per_message"
        )
        self._available = self.capacity_per_tick

    def prepare_tick(self, now: float) -> None:
        self._available = self.capacity_per_tick
        # CPU, RAM and network describe this tick's processing; disk is a level.
        self.usage.cpu_per_instance = 0.0
        self.usage.ram_per_instance = 0.0
        self.usage.network_per_instance = 0.0

    def capacity_for(self, delivery, now: float) -> int:
        if self._available is None:
            return delivery.batch.count
        return max(0, min(delivery.batch.count, self._available))

    def on_accept(self, delivery, accepted, now: float) -> None:
        super().on_accept(delivery, accepted, now)
        if self._available is not None:
            self._available -= accepted.count
        if accepted.count <= 0:
            return
        instances = self.settings.instances
        self.usage.cpu_per_instance += (
            accepted.count * self.cpu_per_message / instances
        )
        self.usage.ram_per_instance += (
            accepted.count * self.ram_bytes_per_message / instances
        )
        self.usage.disk_per_instance += (
            accepted.count * self.disk_bytes_per_message / instances
        )
        if self.settings.network_per_instance > 0:
            self.usage.network_per_instance += accepted.total_bytes / instances


@register_node_type("queue")
class QueueNode(Node):
    """A buffered message queue with bounded writes, reads and retention.

    The node receives ``write_interaction``, accepts up to its write capacity,
    and accumulates accepted messages in a FIFO backlog.  Each tick it first
    discards messages that have waited ``retention`` seconds, then drains up to
    its read capacity into ``read_interaction`` work toward the receivers of
    that interaction (resolved from the node's outgoing edges).  Rejected reads
    are retried through the normal task machinery; the backlog only contains
    messages that have not yet been handed to a consumer or expired.
    """

    def __init__(
        self,
        *,
        node_id: str,
        interactions=(),
        settings=None,
        observation_retention: float = 60.0,
        write_interaction: str,
        read_interaction: str,
        write_capacity_per_tick: int | None = None,
        write_capacity_per_instance_per_tick: int | None = None,
        read_capacity_per_tick: int | None = None,
        read_capacity_per_instance_per_tick: int | None = None,
        retention: float | None = None,
        cpu_per_message: float = 0.0,
        ram_bytes_per_message: float = 0.0,
        topic: str = "events-raw",
        consumergroup: str = "consumer",
        produce_base_ms: float = 1.0,
        produce_queue_coefficient: float = 4.0,
        broker_log_flush_ms: float = 1.0,
        seed: int = 0,
    ) -> None:
        super().__init__(
            node_id,
            interactions,
            settings=settings,
            observation_retention=observation_retention,
        )
        self.write_interaction = write_interaction
        self.read_interaction = read_interaction

        write_definition = self.interactions.get(write_interaction)
        if write_definition is None:
            raise ValueError(
                f"queue node {node_id!r} does not receive {write_interaction!r}"
            )
        caused = next(
            (
                item
                for item in write_definition.caused
                if item.interaction.name == read_interaction
            ),
            None,
        )
        if caused is None:
            raise ValueError(
                f"{read_interaction!r} is not caused by {write_interaction!r} "
                f"on queue node {node_id!r}"
            )
        self._read_caused = caused

        self.write_capacity = _resolve_capacity(
            self.settings.instances,
            write_capacity_per_tick,
            write_capacity_per_instance_per_tick,
            "write_capacity",
        )
        self.read_capacity = _resolve_capacity(
            self.settings.instances,
            read_capacity_per_tick,
            read_capacity_per_instance_per_tick,
            "read_capacity",
        )
        if retention is not None and retention <= 0:
            raise ValueError("retention must be positive simulated seconds")
        self.retention = retention
        self.cpu_per_message = _cost(cpu_per_message, "cpu_per_message")
        self.ram_bytes_per_message = _cost(
            ram_bytes_per_message, "ram_bytes_per_message"
        )
        if not topic:
            raise ValueError("topic must be non-empty")
        if not consumergroup:
            raise ValueError("consumergroup must be non-empty")
        if produce_base_ms < 0 or produce_queue_coefficient < 0:
            raise ValueError("produce latency parameters must be non-negative")
        self.topic = topic
        self.consumergroup = consumergroup
        self.produce_base_seconds = produce_base_ms / 1000.0
        self.produce_queue_coefficient = produce_queue_coefficient
        self.broker_log_flush_ms = broker_log_flush_ms
        self._rng = random.Random(seed)
        self._writes_previous_tick = 0
        self._writes_this_tick = 0
        self._rebalance_recorded = False
        self._available_writes = self.write_capacity
        self.backlog_messages = 0
        self.peak_backlog_messages = 0
        self.backlog_bytes = 0
        # Cumulative counts kept for inspection and tests; the exported
        # Prometheus counters remain the source of truth for datasets.
        self.drained_messages = 0
        self.expired_messages = 0
        # FIFO batches of (accepted_at, message_count, bytes_per_message,
        # arrived_at).  Messages of the same arrival tick share one batch;
        # ``arrived_at`` is the origin stamped by the ingress service.
        self._backlog: deque[tuple[float, int, int, float | None]] = deque()

    # -- resource usage ------------------------------------------------

    def _charge(self, messages: int, byte_count: int) -> None:
        """Add this tick's processing cost for writes or reads."""
        if messages <= 0:
            return
        instances = self.settings.instances
        self.usage.cpu_per_instance += messages * self.cpu_per_message / instances
        if self.settings.network_per_instance > 0:
            self.usage.network_per_instance += byte_count / instances

    def _refresh_backlog_usage(self) -> None:
        """RAM and disk are levels derived from the current backlog."""
        instances = self.settings.instances
        self.usage.ram_per_instance = (
            self.backlog_messages * self.ram_bytes_per_message / instances
        )
        self.usage.disk_per_instance = self.backlog_bytes / instances

    # -- write side ----------------------------------------------------

    def utilization(self) -> float:
        """Write utilization of the last completed tick."""
        if not self.write_capacity:
            return 0.0
        return min(1.0, self._writes_previous_tick / self.write_capacity)

    def response_latency(self, now: float) -> float:
        """Produce acknowledgement latency in seconds at the last tick's load."""
        usage = min(self.utilization(), 0.999)
        return self.produce_base_seconds * (
            1.0 + self.produce_queue_coefficient * usage / (1.0 - usage)
        )

    def _sample(self, mean: float) -> float:
        return self._rng.expovariate(1.0 / mean) if mean > 0 else 0.0

    def _record_lag(self, now: float) -> None:
        self.record_gauge(
            now,
            "kafka_consumergroup_lag",
            self.backlog_messages,
            consumergroup=self.consumergroup,
            topic=self.topic,
        )

    def _record_broker_gauges(self, now: float) -> None:
        usage = self.utilization()
        latency = self.response_latency(now)
        self.record_gauge(
            now,
            "kafka_broker_request_handler_idle_ratio",
            max(0.0, 1.0 - usage),
        )
        self.record_gauge(
            now,
            "kafka_broker_network_processor_idle_ratio",
            max(0.0, 1.0 - 0.5 * usage),
        )
        self.record_gauge(
            now,
            "kafka_broker_request_queue_size",
            usage / max(1e-6, 1.0 - usage),
        )
        self.record_gauge(
            now,
            "kafka_broker_request_time_p99_ms",
            latency * 1000.0,
            request="Produce",
        )
        self.record_gauge(
            now, "kafka_broker_log_flush_p99_ms", self.broker_log_flush_ms
        )

    def prepare_tick(self, now: float) -> None:
        self._writes_previous_tick = self._writes_this_tick
        self._writes_this_tick = 0
        self._available_writes = self.write_capacity
        self.usage.cpu_per_instance = 0.0
        self.usage.network_per_instance = 0.0
        if not self._rebalance_recorded:
            # The stand creates these series at startup so rules have a zero.
            self.record_counter(
                now, "consumer_rebalances_total", 0.0, topic=self.topic
            )
            self._rebalance_recorded = True
        self._expire(now)
        self._drain(now)
        self._record_broker_gauges(now)
        # A scrape sees the backlog after this tick's expiry and drain.
        self._record_lag(now)

    def receive(self, delivery, now: float) -> int:
        accepted = super().receive(delivery, now)
        rejected = delivery.batch.count - accepted
        if rejected > 0 and delivery.interaction == self.write_interaction:
            self.record_counter(
                now,
                "producer_messages_total",
                rejected,
                service=delivery.sender,
                topic=self.topic,
                result="error",
            )
        return accepted

    def capacity_for(self, delivery, now: float) -> int:
        if self._available_writes is None:
            return delivery.batch.count
        return max(0, min(delivery.batch.count, self._available_writes))

    def on_accept(self, delivery, accepted, now: float) -> None:
        super().on_accept(delivery, accepted, now)
        if self._available_writes is not None:
            self._available_writes -= accepted.count
        self._charge(accepted.count, accepted.total_bytes)
        if accepted.count <= 0:
            return
        self._writes_this_tick += accepted.count
        self.record_counter(
            now,
            "kafka_topic_partition_current_offset",
            accepted.count,
            topic=self.topic,
        )
        self.record_counter(
            now,
            "kafka_broker_messagesinpersec_total",
            accepted.count,
        )
        self.record_counter(
            now,
            "kafka_broker_bytesinpersec_total",
            accepted.total_bytes,
        )
        self.record_counter(
            now,
            "producer_messages_total",
            accepted.count,
            service=delivery.sender,
            topic=self.topic,
            result="ok",
        )
        latency = self.response_latency(now)
        self.record_observations(
            now,
            "producer_send_seconds",
            [self._sample(latency) for _ in range(accepted.count)],
            service=delivery.sender,
            topic=self.topic,
        )

    def _add_caused_work(
        self,
        interaction_name: str,
        accepted,
        now: float,
        arrived_at: float | None = None,
    ) -> None:
        if interaction_name != self.write_interaction:
            super()._add_caused_work(interaction_name, accepted, now, arrived_at)
            return
        self.backlog_messages += accepted.count
        if self.backlog_messages > self.peak_backlog_messages:
            self.peak_backlog_messages = self.backlog_messages
        self.backlog_bytes += accepted.total_bytes
        self._backlog.append(
            (now, accepted.count, accepted.bytes_per_message, arrived_at)
        )
        self._refresh_backlog_usage()
        # The lag gauge is recorded once per tick in ``prepare_tick``.

    # -- read side -----------------------------------------------------

    def _expire(self, now: float) -> int:
        """Drop messages that have spent ``retention`` seconds in the backlog."""
        if self.retention is None:
            return 0
        expired = 0
        expired_bytes = 0
        while self._backlog:
            accepted_at, count, bytes_per_message, _ = self._backlog[0]
            if now - accepted_at < self.retention - TIME_EPSILON:
                break
            self._backlog.popleft()
            expired += count
            expired_bytes += count * bytes_per_message
        if expired:
            self.backlog_messages -= expired
            self.backlog_bytes -= expired_bytes
            self.expired_messages += expired
            self._refresh_backlog_usage()
            self.record_counter(
                now,
                "consumer_evicted_messages_total",
                expired,
                service=self.consumergroup,
                topic=self.topic,
            )
            self.observations.log(
                now,
                "messages_expired",
                level="warning",
                messages=expired,
                retention=self.retention,
            )
        return expired

    def _take(self, count: int, now: float) -> tuple[int, int, list[float], float | None]:
        """Remove up to ``count`` messages from the front of the FIFO backlog.

        Returns the taken count, bytes, one wait sample per message and the
        origin of the taken messages: the earliest ``arrived_at`` stamped by
        the ingress service, or the oldest batch's acceptance time when none
        was stamped.
        """
        taken = 0
        taken_bytes = 0
        waits: list[float] = []
        first_arrival: float | None = None
        origin: float | None = None
        while taken < count and self._backlog:
            accepted_at, size, bytes_per_message, arrived_at = self._backlog[0]
            chunk = min(size, count - taken)
            taken += chunk
            taken_bytes += chunk * bytes_per_message
            if first_arrival is None:
                first_arrival = accepted_at
            if arrived_at is not None and (origin is None or arrived_at < origin):
                origin = arrived_at
            waits.extend([now - accepted_at] * chunk)
            if chunk == size:
                self._backlog.popleft()
            else:
                self._backlog[0] = (
                    accepted_at,
                    size - chunk,
                    bytes_per_message,
                    arrived_at,
                )
        if taken:
            self.backlog_messages -= taken
            self.backlog_bytes -= taken_bytes
            self._refresh_backlog_usage()
        return taken, taken_bytes, waits, origin if origin is not None else first_arrival

    def _drain(self, now: float) -> None:
        if self.backlog_messages <= 0:
            return
        receivers = self.receivers_for(self._read_caused)
        if not receivers:
            return

        capacity = (
            self.backlog_messages
            if self.read_capacity is None
            else self.read_capacity
        )
        drained, drained_bytes, waits, origin = self._take(
            min(self.backlog_messages, capacity), now
        )
        if drained <= 0:
            return

        self.drained_messages += drained
        self._charge(drained, drained_bytes)
        due = now + self._read_caused.delay
        self.schedule(
            self.read_interaction,
            due,
            [
                TrafficSpec(
                    receiver=receiver,
                    count=drained,
                    profile=self._read_caused.profile,
                    arrived_at=origin,
                )
                for receiver in receivers
            ],
        )
        for receiver in receivers:
            self.record_observations(
                now,
                "consumer_wait_seconds",
                waits,
                service=receiver,
                topic=self.topic,
            )
        self.record_counter(
            now,
            "kafka_consumergroup_current_offset",
            drained,
            consumergroup=self.consumergroup,
            topic=self.topic,
        )
        self.record_counter(
            now, "kafka_broker_bytesoutpersec_total", drained_bytes
        )


# Kafka is the queue-shaped node in the reference pipeline.
register_node_type("kafka", QueueNode)
