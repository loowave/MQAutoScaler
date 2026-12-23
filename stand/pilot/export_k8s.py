#!/usr/bin/env python3
"""Export ``mq:*`` recording rules from a Kubernetes Prometheus to Parquet."""
import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

SELECTOR = '{__name__=~"mq:.+"}'
STEP_S = 5


def parse_timestamp(value):
    """Accept a Unix epoch or an ISO 8601 timestamp."""
    try:
        return float(value)
    except (TypeError, ValueError):
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return moment.timestamp()


def query_range(prom, start, end, step=STEP_S, manifest=None):
    """Return long-form rows, optionally limited to recording rule names."""
    params = urlencode({"query": SELECTOR, "start": start, "end": end, "step": step})
    with urlopen(f"{prom.rstrip('/')}/api/v1/query_range?{params}", timeout=300) as response:
        payload = json.load(response)
    if payload.get("status") != "success":
        raise RuntimeError(f"Prometheus query_range failed: {payload}")
    allowed = set(manifest) if manifest is not None else None
    rows = []
    for series in payload["data"]["result"]:
        labels = dict(series["metric"])
        name = labels.pop("__name__", None)
        if not name or (allowed is not None and name not in allowed):
            continue
        for timestamp, sample in series["values"]:
            value = float(sample)
            rows.append({**labels, "run_id": None, "backend": "stand", "ts": float(timestamp),
                         "t_offset_s": round(float(timestamp) - start, 3), "metric": name,
                         "value": value if math.isfinite(value) else None})
    return rows


def export_metrics(prom, start, end, run_id, out, manifest=None):
    """Write Prometheus recording rules to ``out/metrics.parquet``."""
    if end < start:
        raise ValueError("end must be greater than or equal to start")
    output = Path(out)
    output.mkdir(parents=True, exist_ok=True)
    path = output / "metrics.parquet"
    if path.exists():
        raise FileExistsError(f"refusing to overwrite {path}")
    rows = query_range(prom, start, end, STEP_S, manifest)
    for row in rows:
        row["run_id"] = run_id
    if not rows:
        raise RuntimeError("Prometheus returned no mq:* samples for this interval")

    import pandas as pd

    pd.DataFrame(rows).to_parquet(path, index=False)
    return path, len(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prom", default="http://localhost:9090")
    parser.add_argument("--start", required=True, help="Unix epoch or ISO 8601 timestamp")
    parser.add_argument("--end", required=True, help="Unix epoch or ISO 8601 timestamp")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--out", required=True, type=Path, help="run output directory")
    parser.add_argument("--manifest", nargs="+", help="optional mq:* recording rule names to export")
    args = parser.parse_args(argv)
    try:
        start, end = parse_timestamp(args.start), parse_timestamp(args.end)
        path, count = export_metrics(args.prom, start, end, args.run_id, args.out, args.manifest)
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError) as error:
        parser.exit(1, f"export failed: {error}\n")
    print(f"{path}: {count} rows")


if __name__ == "__main__":
    main()
