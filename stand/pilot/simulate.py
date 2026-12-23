"""Воспроизводит профиль пилота в mqsim и сохраняет метрики в Parquet."""
import argparse
import hashlib
import json
from collections import Counter
from itertools import groupby
from pathlib import Path

from load import schedule

STEP = 5
WINDOW = 30


def profile_producers(rates):
    producers = []
    start = 0
    for rate, group in groupby(rates):
        stop = start + sum(1 for _ in group)
        if rate:
            producers.append(dict(id=f"client-{start}", rate=rate, start=start, stop=stop,
                                  target="backend", interaction="client_request", batch_size=10,
                                  bytes_per_message=512))
        start = stop
    return producers


def trailing_rate(counts, end):
    return sum(counts.get(second, 0) for second in range(end - WINDOW + 1, end + 1)) / WINDOW


def metric_series(manager, nodes, name):
    counts = Counter()
    for node in nodes:
        for sample in manager.metric_samples(node, name):
            counts[int(sample.timestamp)] += sample.value
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", type=Path)
    parser.add_argument("--simulator", type=Path, required=True, help="каталог simulator ветки коллеги")
    parser.add_argument("--revision", required=True, help="коммит эмулятора для метаданных")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--end-s", type=int, required=True)
    parser.add_argument("--calibrate-rps", type=int, help="общая скорость чтения Kafka в сообщениях/с")
    args = parser.parse_args()
    if args.calibrate_rps is not None and args.calibrate_rps <= 0:
        parser.error("--calibrate-rps must be positive")

    import pyarrow as pa
    import pyarrow.parquet as pq
    import yaml
    from mqsim import load_experiment

    config_dir = args.simulator / "examples" / "pipeline"
    profile = args.profile.read_bytes()
    text = profile.decode("utf-8")
    rates = [0] * (len(text.splitlines()) - 1)
    for second, _ in schedule(text):
        rates[second] += 1
    if args.end_s < len(rates):
        parser.error("--end-s must include the complete input profile")

    args.out.mkdir(parents=True, exist_ok=False)
    (args.out / "profile.csv").write_bytes(profile)
    (args.out / "producers.yaml").write_text(yaml.safe_dump({"producers": profile_producers(rates)}))

    nodes = yaml.safe_load((config_dir / "nodes.yaml").read_text())
    if args.calibrate_rps is not None:
        backend = nodes["nodes"]["backend"]
        backend["resources"]["instances"] = 1
        backend["params"]["capacity_per_instance_per_tick"] = max(rates)
        kafka = nodes["nodes"]["kafka"]
        kafka["resources"]["instances"] = 1
        kafka["params"]["read_capacity_per_instance_per_tick"] = args.calibrate_rps
    (args.out / "nodes.yaml").write_text(yaml.safe_dump(nodes))

    experiment = load_experiment(
        *(config_dir / file for file in ("manager.yaml", "edges.yaml", "interactions.yaml")),
        args.out / "nodes.yaml",
        args.out / "producers.yaml",
    )
    experiment.run(args.end_s + 1)  # тики с 0 до end_s включительно
    manager = experiment.manager
    sent = metric_series(manager, experiment.producers, "generated_messages")
    if any(sent[t + 1] != rate for t, rate in enumerate(rates)) or sum(sent.values()) != sum(rates):
        raise RuntimeError("The simulator did not match the CSV per second")
    accepted = metric_series(manager, ("kafka",), "accepted_messages")
    written = metric_series(manager, ("postgres",), "accepted_messages")
    dropped = metric_series(manager, experiment.producers, "dropped_messages")
    expired = metric_series(manager, ("kafka",), "expired_messages")
    backlog = {int(s.timestamp): s.value for s in manager.metric_samples("kafka", "backlog_messages")}
    if not backlog or args.end_s not in backlog:
        raise RuntimeError("Missing Kafka observation at the end of the run")

    rows = []
    for end in range(0, args.end_s + 1, STEP):
        points = (
            ("sent_rps", "requests/s", trailing_rate(sent, end), {"endpoint": "publish"}),
            ("accepted_rps", "events/s", trailing_rate(accepted, end), {}),
            ("written_rps", "events/s", trailing_rate(written, end), {}),
            ("queue_backlog", "messages", backlog[end], {"topic": "events-raw"}),
        )
        for name, unit, value, labels in points:
            rows.append(dict(run_id=args.out.name, backend="sim", t_offset_s=end,
                             metric=name, unit=unit, value=value,
                             endpoint=labels.get("endpoint"), topic=labels.get("topic")))
    pq.write_table(pa.Table.from_pylist(rows), args.out / "metrics.parquet")

    summary = dict(planned=sum(rates), generated=int(sum(sent.values())),
                   kafka_accepted=int(sum(accepted.values())), written=int(sum(written.values())),
                   producer_dropped=int(sum(dropped.values())), kafka_expired=int(sum(expired.values())),
                   peak_kafka_backlog=int(max(backlog.values())), final_kafka_backlog=int(backlog[args.end_s]),
                   first_zero_backlog_after_load_s=next(
                       (t for t in range(len(rates), args.end_s + 1) if backlog.get(t) == 0), None),
                   metric_points=len(rows))
    metadata = dict(run_id=args.out.name, backend="sim", simulator_revision=args.revision,
                    profile_sha256=hashlib.sha256(profile).hexdigest(),
                    end_s=args.end_s, step_s=STEP, window_s=WINDOW, tick_s=1,
                    calibrated_read_capacity_rps=args.calibrate_rps)
    for name, data in (("summary.json", summary), ("run.yaml", metadata)):
        (args.out / name).write_text(json.dumps(data, indent=2) + "\n")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
