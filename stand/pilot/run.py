"""Запускает изолированный пилот и выгружает его метрики из Prometheus."""
import argparse
import hashlib
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

from load import schedule

PILOT = Path(__file__).resolve().parent
LAG = 'sum by (topic) (kafka_consumergroup_lag{consumergroup="processor",topic="events-raw"})'
SENT = "sum by (endpoint) (rate(pilot_http_sent_total[30s]))"
HTTP_RESULTS = "sum by (endpoint) (rate(pilot_http_results_total[30s]))"
METRICS = {
    "sent_rps": ("requests/s", SENT),
    "accepted_rps": ("events/s", "sum(rate(platform_events_received_total[30s]))"),
    "availability": ("ratio", 'sum by (endpoint) (rate(pilot_http_results_total{result="accepted"}[30s])) / (' + HTTP_RESULTS + " > 0)"),
    "http_p95": ("s", "histogram_quantile(0.95, sum by (endpoint, le) (rate(pilot_http_duration_seconds_bucket[30s])))"),
    "queue_lag": ("messages", LAG),
    "written_rps": ("events/s", "sum(rate(platform_events_processed_total[30s]))"),
    "e2e_p95": ("s", "histogram_quantile(0.95, sum by (le) (rate(platform_event_end_to_end_seconds_bucket[30s])))"),
    "generator_dropped_rps": ("requests/s", "sum by (endpoint) (rate(pilot_http_dropped_total[30s]))"),
    "lost_rps": ("events/s", "sum(rate(platform_events_lost_total[30s]))"),
}


def series_points(series, run_id, start, name, unit):
    for item in series:
        labels = {key: value for key, value in item["metric"].items() if key != "__name__"}
        for timestamp, sample in item["values"]:
            value = float(sample)
            yield {**labels, "run_id": run_id, "backend": "stand", "ts": timestamp,
                   "t_offset_s": round(timestamp - start, 3), "metric": name, "unit": unit,
                   "value": value if math.isfinite(value) else None}


def prom(url, method, **params):
    endpoint = f"{url}/api/v1/{method}?{urlencode(params)}"
    with urlopen(endpoint, timeout=30) as response:
        payload = json.load(response)
    if payload["status"] != "success":
        raise RuntimeError(f"Prometheus returned: {payload}")
    return payload["data"]["result"]


def wait_for(get, timeout, description):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = get()
        if value is not None:
            return value
        time.sleep(2)
    raise RuntimeError(f"Timeout: {description}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", type=Path)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--replicas", type=int, default=2, choices=range(1, 7))
    parser.add_argument("--drain-timeout", type=int, default=180)
    parser.add_argument("--out", type=Path, default=PILOT.parent / "datasets")
    parser.add_argument("--docker", default="docker", help='например, "sudo -n docker"')
    parser.add_argument("--keep-up", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", args.run_id) or args.drain_timeout <= 0:
        parser.error("Invalid run ID or drain timeout")

    import pandas as pd

    profile = args.profile.read_text()
    planned = sum(1 for _ in schedule(profile))
    duration = len(profile.splitlines()) - 1
    directory = (args.out / args.run_id).resolve()
    directory.mkdir(parents=True)
    shutil.copyfile(args.profile, directory / "profile.csv")
    env_args = ["env", f"RUN_ID={args.run_id}", f"RUN_DIR={directory}",
                f"PILOT_UID={os.getuid()}", f"PILOT_GID={os.getgid()}"]
    docker = shlex.split(args.docker)
    if docker[0] == "sudo":
        docker = [*docker[:-1], *env_args, docker[-1]]
    else:
        docker = [*env_args, *docker]
    prefix = [*docker, "compose", "-f", str(PILOT / "compose.yaml"), "-p", f"mqpilot-{args.run_id}"]

    def compose(*command, capture=False, check=True):
        return subprocess.run([*prefix, *command], check=check, text=True,
                              stdout=subprocess.PIPE if capture else None).stdout

    def snapshot(query):
        rows = prom(url, "query", query=query)
        return float(rows[0]["value"][1]) if len(rows) == 1 else None

    print(f"{args.run_id}: starting stack for {planned} requests over {duration}s", flush=True)
    try:
        compose("build", "ingest")  # один образ для ingest и processor
        compose("up", "-d", "--no-build", "--wait", "--wait-timeout", "120",
                "--scale", f"processor={args.replicas}")
        url = "http://" + compose("port", "prometheus", "9090", capture=True).strip()
        wait_for(lambda: True if snapshot('sum(up{job="processor"})') == args.replicas
                 and snapshot('sum(up{job=~"ingest|kafka-exporter|postgres"})') == 3 else None,
                 60, "Prometheus targets")
        print("Targets ready. Starting the load generator", flush=True)
        compose("up", "-d", "--build", "load")
        result = directory / "load.json"
        load = wait_for(lambda: json.loads(result.read_text()) if result.exists() else None,
                        duration + 65, "load generator")
        print(f"Load complete: {load['sent']} sent, {load['accepted_202']} HTTP 202. Waiting for Kafka", flush=True)
        # Два последовательных scrape после завершения HTTP защищают от старого нулевого lag.
        deadline = time.monotonic() + args.drain_timeout
        final_lag = None
        zero_samples = 0
        while time.monotonic() < deadline and zero_samples < 2:
            time.sleep(5)
            final_lag = snapshot(LAG)
            zero_samples = zero_samples + 1 if final_lag == 0 else 0
        drained = zero_samples == 2
        end = time.time()

        start = load["start"]
        points = []
        missing = []
        for name, (unit, query) in METRICS.items():
            rows = list(series_points(prom(url, "query_range", query=query, start=start, end=end, step=5),
                                      args.run_id, start, name, unit))
            if not any(row["value"] is not None for row in rows):
                missing.append(name)
            points.extend(rows)
        if points:
            pd.DataFrame(points).to_parquet(directory / "metrics.parquet", index=False)

        offset = lambda moment: datetime.fromtimestamp(moment, timezone.utc).isoformat()
        metadata = dict(run_id=args.run_id, backend="stand", start_utc=offset(start),
                        end_utc=offset(end), step_s=5, window_s=30, processor_replicas=args.replicas,
                        kafka_partitions=6, event_payload_bytes=512,
                        cpu_limits=dict(ingest=1.5, kafka=2, processor_per_replica=0.5, postgres=1),
                        profile_sha256=hashlib.sha256((directory / "profile.csv").read_bytes()).hexdigest())
        (directory / "run.yaml").write_text(json.dumps(metadata, indent=2) + "\n")  # JSON is valid YAML
        stored = int(compose("exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "platform",
                             "-Atc", "SELECT count(*) FROM events", capture=True).strip())
        accepted = snapshot("sum(platform_events_received_total)")
        lost = snapshot("sum(platform_events_lost_total)")
        evicted = snapshot("sum(consumer_evicted_messages_total)")
        summary = {**load, "accepted_prometheus": accepted, "stored": stored, "lost": lost,
                   "evicted": evicted, "drained": drained,
                   "final_lag": final_lag, "unaccounted_accepted": (
                       int(accepted) - stored - int(lost) - int(evicted)
                       if accepted is not None and lost is not None and evicted is not None else None
                   ), "missing_metrics": missing, "metric_points": len(points)}
        (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps({key: value for key, value in summary.items() if not key.endswith("_by_second")}),
              flush=True)
        if missing:
            raise RuntimeError(f"No finite data for {', '.join(missing)}")
        if load["sent"] + load["dropped"] != planned:
            raise RuntimeError("The generator did not account for all planned requests")
        if load["dropped"] or load["sent_by_second"] != load["planned_by_second"]:
            raise RuntimeError("The generator did not match the per-second schedule")
        if load["sent"] != load["accepted_202"] + load["rejected"] + load["transport_errors"]:
            raise RuntimeError("The generator did not account for all HTTP results")
        if not load["transport_errors"] and accepted != load["accepted_202"]:
            raise RuntimeError("Client HTTP 202 count differs from the accepted counter")
        if drained and summary["unaccounted_accepted"] != 0:
            raise RuntimeError("Accepted events do not match stored and lost events")
    finally:
        if not (directory / "summary.json").exists():
            logs = compose("--profile", "load", "logs", "--no-color", capture=True, check=False)
            (directory / "compose.log").write_text(logs or "")
        if not args.keep_up:
            compose("--profile", "load", "down", "--volumes", "--timeout", "8", check=False)


if __name__ == "__main__":
    main()
