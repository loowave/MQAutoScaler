"""Run the client -> backend -> Kafka -> consumer -> Postgres pipeline.

Besides printing per-node totals, this writes one matplotlib figure per node
with its labelled series and resource utilization over simulated time.
"""

from __future__ import annotations

from pathlib import Path

from metric_plots import write_plots
from mqsim import QueueNode, TrafficProducer, load_experiment


def summarize(node) -> str:
    parts: list[str] = []
    if isinstance(node, TrafficProducer):
        parts.append(f"generated={node.generated}")
    if isinstance(node, QueueNode):
        parts.append(f"backlog={node.backlog_messages}")
        parts.append(f"drained={node.drained_messages}")
        if node.expired_messages:
            parts.append(f"expired={node.expired_messages}")
    parts.append(f"accepted={node.usage.messages}")
    return ", ".join(parts)


def main() -> None:
    config_dir = Path(__file__).parent / "pipeline"
    experiment = load_experiment(*sorted(config_dir.glob("*.yaml")))
    experiment.run(30)

    print(f"now={experiment.manager.now}")
    for node_id, node in sorted(experiment.nodes.items()):
        print(f"{node_id}: {summarize(node)}")

    lag = experiment.manager.series_samples("kafka", "kafka_consumergroup_lag")
    print(
        "kafka consumer lag (last 10 ticks):",
        [(sample.timestamp, sample.value) for sample in lag[-10:]],
    )

    output_dir = Path(__file__).parent / "plots/pipeline"
    paths = write_plots(experiment.manager, output_dir)
    print(f"wrote {len(paths)} metric plots:")
    for path in paths:
        print(f"  {path}")


if __name__ == "__main__":
    main()
