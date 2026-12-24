"""Package the real pilot runs for mqsim, including the requested replica matrix."""

import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

import pandas as pd

REPLICA_RUNS = {
    "steps-wide": ("s1-steps-wide-n1", "s1-steps-wide", "misha-steps-wide-n3"),
    "latency-ladder": ("misha-latency-ladder-n1", "s1-latency-ladder", "misha-latency-ladder-n3"),
}
REQUIRED_COLUMNS = ["run_id", "backend", "t_offset_s", "metric", "value"]


def read_json(path):
    return json.loads(path.read_text())


def select_runs(root, allow_pending):
    for group in ("baseline", "repeats", "scale"):
        index = read_json(root / f"s1-{group}.json")
        for result in index.values():
            if result["status"] != "ok":
                raise ValueError(f"Unsuccessful stand run: {result['path']}")
            yield root / Path(result["path"]).relative_to("datasets/runs"), group
    for profile, run_ids in REPLICA_RUNS.items():
        for run_id in run_ids:
            path = root / profile / "stand" / run_id
            if path.name.startswith("misha-") and (not allow_pending or (path / "load.log").is_file()):
                yield path, "scale"


def package_run(package, path, group, stand_commit):
    metadata = read_json(path / "run.yaml")
    profile = read_json(path / "meta.json")
    summary = read_json(path / "summary.json")
    run_id = metadata["run_id"]
    if not summary["drained"] or not summary["profile_exact"] or summary["transport_errors"]:
        raise ValueError(f"Incomplete handoff run: {run_id}")
    if hashlib.sha256((path / "profile.csv").read_bytes()).hexdigest() != profile["profile_sha256"]:
        raise ValueError(f"Profile checksum mismatch: {run_id}")

    metadata.update({
        "profile": profile["name"], "scale": 1,
        "overlay": "stand/manifests/overlays/pilot", "stand_commit": metadata.get("stand_commit") or stand_commit,
        "policy": "fixed_replicas" if metadata["scale_at"] is None else "scheduled_scale",
        "pre_load_warmup_s": metadata.get("pre_load_warmup_s", metadata["warmup_s"]),
        "warmup_s": profile["warmup_s"],
    })
    parquet = path / "metrics.parquet"
    points = pd.read_parquet(parquet)
    if not points["t_offset_s"].mod(metadata["step_s"]).eq(0).all():
        raise ValueError(f"Unexpected sample grid: {run_id}")
    if set(points["run_id"]) != {run_id} or set(points["backend"]) != {"stand"}:
        raise ValueError(f"Unexpected series origin: {run_id}")
    lag = points.loc[
        (points["metric"] == "mq:kafka_lag") & (points["topic"] == "events-raw")
        & (points["consumergroup"] == "enricher"), "value"
    ]
    summary["peak_lag_in_configured_window"] = float(lag.max()) if lag.notna().any() else None
    e2e_p95 = points.loc[
        (points["metric"] == "mq:biz_end_to_end_seconds:p95")
        & (points["t_offset_s"] >= metadata["warmup_s"]), "value"
    ]
    summary["mean_e2e_p95_after_warmup_s"] = float(e2e_p95.mean()) if e2e_p95.notna().any() else None
    summary["lost"] = summary["prometheus_counter_delta"]["lost"]
    summary["evicted"] = summary["prometheus_counter_delta"]["evicted"]

    target = Path("datasets/runs") / profile["name"] / "stand" / run_id
    for name in ("profile.csv", "meta.json", "metrics.parquet", "events.jsonl", "extended/metrics.parquet"):
        if (path / name).is_file():
            package.write(path / name, (target / name).as_posix())
    for name, content in (("run.yaml", metadata), ("summary.json", summary)):
        package.writestr((target / name).as_posix(), json.dumps(content, indent=2) + "\n")

    # The simulator labels PostgreSQL operations by the sink, the scraper by the caller.
    pg_write = ((points["metric"] == "mq:db_operations:rate30s") & (points["db"] == "postgres")
                & (points["op"] == "write_result") & (points["service"] == "enricher"))
    points.loc[pg_write, "service"] = "postgres"
    labels = sorted(set(points.columns) - set(REQUIRED_COLUMNS) - {"ts"})
    package.writestr((target / "metrics.csv").as_posix(), points.to_csv(index=False, columns=REQUIRED_COLUMNS + labels))
    return {"group": group, "profile": profile["name"], "run_id": run_id,
            "replicas": metadata["initial_replicas"], "scale_to": metadata["scale_to"],
            "kafka_partitions": metadata["kafka_partitions"],
            **{name: summary[name] for name in ("sent", "stored", "lost", "dropped",
                "peak_lag_in_configured_window", "lag_at_configured_end", "lag_after_recovery",
                "mean_e2e_p95_after_warmup_s")}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs", type=Path, default=Path("datasets/runs"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--stand-commit", required=True)
    parser.add_argument("--allow-pending-replicas", action="store_true")
    args = parser.parse_args()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    temporary = args.out.with_suffix(".tmp")
    try:
        with ZipFile(temporary, "w", compression=ZIP_DEFLATED, compresslevel=5) as package:
            rows = [package_run(package, path, group, args.stand_commit)
                    for path, group in select_runs(args.runs, args.allow_pending_replicas)]
            counts = {group: sum(row["group"] == group for row in rows) for group in ("baseline", "repeats", "scale")}
            if counts["baseline"] != 11 or counts["repeats"] != 4:
                raise ValueError(f"Incomplete baseline or repeats: {counts}")
            by_id = {row["run_id"]: row for row in rows}
            for run_ids in REPLICA_RUNS.values():
                for replicas, run_id in enumerate(run_ids, start=1):
                    if run_id not in by_id and args.allow_pending_replicas:
                        continue
                    row = by_id[run_id]
                    if row["replicas"] != replicas or row["scale_to"] is not None:
                        raise ValueError(f"Wrong replica configuration for {run_id}")
            table = io.StringIO()
            writer = csv.DictWriter(table, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
            package.writestr("runs.csv", table.getvalue())
            pending = sorted({run_id for run_ids in REPLICA_RUNS.values() for run_id in run_ids} - by_id.keys())
            package.writestr("README.md", f"""# MQAutoScaler pilot stand handoff

The archive contains {len(rows)} write-only stand runs and a run index (`runs.csv`).
Pending replica runs: {', '.join(pending) if pending else 'none'}.

Use `datasets/runs/<profile>/stand/<run_id>/metrics.csv` for direct `mqsim compare` or `mqsim fit`.
The CSV uses elapsed seconds and canonical `mq:*` labels. Only the PostgreSQL
`write_result` caller label is mapped from `enricher` to `postgres` in CSV.
The original Prometheus Parquet retains the caller label and scrape time.

The pilot is `publish -> ingest -> events-raw -> enricher -> PostgreSQL`.
Profile counts are replayed as supplied (scale 1); all runs use six Kafka partitions.
Zero-load latency samples are empty when there are no observations.
""")
            for name in ("comparison.csv", "comparison.json", "model/metrics.json"):
                path = args.runs / "analysis" / name
                if path.is_file():
                    package.write(path, f"analysis/{name}")
        with ZipFile(temporary) as package:
            if package.testzip() is not None:
                raise ValueError("Invalid handoff archive")
        temporary.replace(args.out)
    finally:
        temporary.unlink(missing_ok=True)
    print(f"{args.out}: {len(rows)} runs")


if __name__ == "__main__":
    main()
