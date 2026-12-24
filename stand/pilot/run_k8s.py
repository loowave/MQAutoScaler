"""Run a profile on the three-node pilot cluster and export real Prometheus data."""
import argparse
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

from run import wait_for
from export_k8s import export_metrics

PILOT = Path(__file__).resolve().parent
LAG = 'sum(kafka_consumergroup_lag{consumergroup="enricher",topic="events-raw"})'
COUNTERS = {
    "accepted": "sum(platform_events_received_total)",
    "lost": 'sum(platform_events_lost_total{stage="enricher"})',
    "evicted": 'sum(consumer_evicted_messages_total{topic="events-raw",service="enricher"})',
}


def kubectl(*args, data=None, check=True):
    return subprocess.run(["kubectl", *args], input=data, text=True,
                          capture_output=True, check=check)


def value(prom, query):
    url = f"{prom}/api/v1/query?{urlencode({'query': query})}"
    with urlopen(url, timeout=15) as response:
        payload = json.load(response)
    if payload["status"] != "success":
        raise RuntimeError(f"Prometheus query failed: {query}")
    result = payload["data"]["result"]
    return float(result[0]["value"][1]) if len(result) == 1 else None


def check_cluster():
    nodes = json.loads(kubectl("get", "nodes", "-o", "json").stdout)["items"]
    expected = {"infra-cp-mon": {"infra"}, "db": {"data"}, "app-load": {"app", "load"}}
    actual = {
        node["metadata"]["name"]: {
            role for role in ("infra", "data", "app", "load")
            if node["metadata"]["labels"].get(f"mqautoscaler/{role}") == "true"
        }
        for node in nodes
    }
    if actual != expected:
        raise RuntimeError(f"Unexpected cluster nodes or roles: {actual}")


def pod_manifest(name, args, warmup):
    return {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "namespace": "load",
                     "labels": {"app.kubernetes.io/name": "pilot-load", "run-id": args.run_id}},
        "spec": {
            "restartPolicy": "Never",
            "nodeSelector": {"mqautoscaler/load": "true"},
            "securityContext": {"runAsUser": 1000, "fsGroup": 1000},
            "containers": [{
                "name": "load", "image": "mqautoscaler/pilot-load:0.1.0", "imagePullPolicy": "Never",
                "env": [
                    {"name": "RUN_ID", "value": args.run_id},
                    {"name": "PROFILE_DIR", "value": "/profile"},
                    {"name": "RESULT_DIR", "value": "/run-data"},
                    {"name": "INGEST_URL", "value": "http://ingest.platform.svc.cluster.local:8080/events"},
                    {"name": "WARMUP_S", "value": str(warmup)},
                ],
                "ports": [{"name": "metrics", "containerPort": 9100}],
                "readinessProbe": {"tcpSocket": {"port": "metrics"}, "periodSeconds": 2},
                "resources": {"requests": {"cpu": "1", "memory": "512Mi"},
                              "limits": {"cpu": "2", "memory": "1Gi"}},
                "volumeMounts": [{"name": "profile", "mountPath": "/profile", "readOnly": True},
                                 {"name": "results", "mountPath": "/run-data"}],
            }],
            "volumes": [{"name": "profile", "configMap": {"name": name}},
                        {"name": "results", "emptyDir": {}}],
        },
    }


def ready_replicas():
    obj = json.loads(kubectl("-n", "platform", "get", "deployment", "enricher", "-o", "json").stdout)
    return obj["status"].get("readyReplicas", 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile_dir", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--replicas", type=int, default=2, choices=range(1, 7))
    parser.add_argument("--scale-at", type=int)
    parser.add_argument("--scale-to", type=int, choices=range(1, 7))
    parser.add_argument("--extra-drain-s", type=int, default=600)
    parser.add_argument("--stand-commit", help="Git revision used to deploy the stand")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", args.run_id):
        parser.error("Invalid run ID")
    if (args.scale_at is None) != (args.scale_to is None):
        parser.error("--scale-at and --scale-to must be provided together")

    profile = (args.profile_dir / "profile.csv").read_bytes()
    meta = json.loads((args.profile_dir / "meta.json").read_text())
    duration = int(meta["duration_s"])
    suggested_drain = int(meta["suggested_drain_s"])
    if meta["tick_s"] != 1 or meta["columns"] != ["publish"]:
        parser.error("Only one publish endpoint with a one-second tick is supported")
    if args.scale_at is not None and not 0 <= args.scale_at < duration:
        parser.error("Scale action must happen during the input profile")
    if meta["profile_sha256"] != hashlib.sha256(profile).hexdigest():
        parser.error("Profile does not match meta.json hash")

    check_cluster()
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(args.profile_dir / "profile.csv", out / "profile.csv")
    shutil.copyfile(args.profile_dir / "meta.json", out / "meta.json")
    name = f"pilot-{args.run_id}"
    warmup = max(70, int(meta.get("warmup_s", 30)))
    prom = "http://127.0.0.1:19090"
    forward = subprocess.Popen(
        ["kubectl", "-n", "monitoring", "port-forward", "svc/kps-prometheus", "19090:9090"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    events = out / "events.jsonl"
    events.touch()

    def record(event, start, **fields):
        with events.open("a") as log:
            log.write(json.dumps({"type": event, "ts": time.time(),
                                  "t_offset_s": round(time.time() - start, 3), **fields}) + "\n")

    def load_file(file):
        result = kubectl("-n", "load", "exec", name, "--", "cat", f"/run-data/{file}", check=False)
        return json.loads(result.stdout) if result.returncode == 0 else None

    def snapshot_or_none():
        try:
            return value(prom, 'sum(up{namespace="platform"})')
        except OSError:
            return None

    def zero_lag():
        sample = value(prom, LAG)
        return True if sample == 0 else None

    try:
        kubectl("-n", "platform", "scale", "deployment/enricher", f"--replicas={args.replicas}")
        kubectl("-n", "platform", "rollout", "status", "deployment/enricher", "--timeout=180s")
        wait_for(snapshot_or_none, 45, "Prometheus API")
        wait_for(lambda: True if value(prom, 'sum(up{namespace="platform"})') == args.replicas + 1
                 and value(prom, 'sum(consumer_assigned_partitions{service="enricher"})') == 6 else None,
                 90, "application metrics and consumer assignments")
        # A new empty broker has no committed offsets until its first message.
        previous_lag = value(prom, LAG)
        first_run = previous_lag is None and value(prom, COUNTERS["accepted"]) == 0
        if not first_run:
            wait_for(zero_lag, 600, "previous queue drained")
        before = {key: value(prom, query) for key, query in COUNTERS.items()}

        config = kubectl("-n", "load", "create", "configmap", name,
                         f"--from-file=profile.csv={out / 'profile.csv'}",
                         f"--from-file=meta.json={out / 'meta.json'}", "--dry-run=client", "-o", "json").stdout
        kubectl("apply", "-f", "-", data=config)
        kubectl("apply", "-f", "-", data=json.dumps(pod_manifest(name, args, warmup)))
        kubectl("-n", "load", "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=120s")
        started = wait_for(lambda: load_file("started.json"), warmup + 50, "load start")
        start = float(started["start"])
        print(f"{args.run_id}: load started, {meta['total_requests']} planned over {duration}s", flush=True)
        requested = False
        observed = False
        deadline = start + duration + 45
        load = None
        while time.time() < deadline:
            if args.scale_at is not None and not requested and time.time() >= start + args.scale_at:
                record("scale_requested", start, replicas=args.scale_to)
                kubectl("-n", "platform", "scale", "deployment/enricher", f"--replicas={args.scale_to}")
                requested = True
            if requested and not observed and ready_replicas() == args.scale_to:
                record("replicas_ready", start, replicas=args.scale_to)
                observed = True
            load = load_file("load.json")
            if load is not None:
                break
            time.sleep(2)
        if load is None:
            raise RuntimeError("Load generator did not publish results")
        (out / "load.json").write_text(json.dumps(load, indent=2) + "\n")
        print(f"{args.run_id}: {load['sent']} sent, {load['accepted_202']} HTTP 202; observing drain", flush=True)

        # Keep identical configured windows on both backends. Also preserve any extra recovery.
        end = start + duration + suggested_drain
        while time.time() < end + 5:
            time.sleep(min(5, max(0, end + 5 - time.time())))
        lag_at_end = value(prom, LAG)
        if lag_at_end is None and meta["total_requests"] == 0:
            lag_at_end = 0
        final_lag = lag_at_end
        recovery_deadline = time.time() + args.extra_drain_s
        while final_lag != 0 and time.time() < recovery_deadline:
            time.sleep(5)
            final_lag = value(prom, LAG)
        time.sleep(10)  # allow final counter scrapes

        metrics_path, metric_points = export_metrics(prom, start, end, args.run_id, out)
        print(f"{args.run_id}: exported {metric_points} Prometheus points", flush=True)
        if time.time() > end + 20 and lag_at_end != 0:
            extra = out / "extended"
            extra.mkdir()
            export_metrics(prom, start, time.time() - 5, args.run_id, extra)

        stored = int(kubectl("-n", "data", "exec", "postgres-0", "-c", "postgres", "--",
                             "psql", "-U", "postgres", "-d", "platform", "-Atc",
                             f"SELECT count(*) FROM events WHERE left(id, {len(args.run_id)+1}) = '{args.run_id}-' "
                             f"AND substring(id FROM {len(args.run_id)+2}) ~ '^[0-9]+$'").stdout.strip())
        after = {key: value(prom, query) for key, query in COUNTERS.items()}
        delta = {key: (after[key] - before[key] if after[key] is not None and before[key] is not None
                       else None) for key in COUNTERS}
        import pandas as pd

        metrics = pd.read_parquet(metrics_path)
        lag = metrics.loc[metrics["metric"] == "mq:kafka_lag"]
        if not lag.empty:
            lag = lag.loc[(lag["topic"] == "events-raw") & (lag["consumergroup"] == "enricher")]
        peak_lag = lag["value"].max()
        summary = {**load, "stored": stored, "prometheus_counter_delta": delta,
                   "lag_at_configured_end": lag_at_end, "lag_after_recovery": final_lag,
                   "peak_lag_in_configured_window": float(peak_lag) if pd.notna(peak_lag) else None,
                   "drained": final_lag == 0, "metric_points": metric_points,
                   "profile_exact": load["planned_by_second"] == load["sent_by_second"]}
        (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        metadata = {
            "run_id": args.run_id, "backend": "stand", "scenario": meta["name"],
            "profile": meta["name"], "scale": 1,
            "overlay": "stand/manifests/overlays/pilot", "stand_commit": args.stand_commit,
            "policy": "fixed_replicas" if args.scale_at is None else "scheduled_scale",
            "profile_sha256": meta["profile_sha256"], "seed": meta["seed"], "tick_s": 1,
            "step_s": 5, "start_utc": datetime.fromtimestamp(start, timezone.utc).isoformat(),
            "end_utc": datetime.fromtimestamp(end, timezone.utc).isoformat(),
            "profile_duration_s": duration, "drain_s": suggested_drain,
            "warmup_s": int(meta.get("warmup_s", 30)), "pre_load_warmup_s": warmup,
            "initial_replicas": args.replicas, "scale_at": args.scale_at, "scale_to": args.scale_to,
            "kafka_partitions": 6, "cpu_limits": {"ingest": 1.5, "enricher_per_replica": 0.5,
                                                 "kafka": 2, "postgres": 1},
        }
        (out / "run.yaml").write_text(json.dumps(metadata, indent=2) + "\n")
        print(json.dumps({key: val for key, val in summary.items() if not key.endswith("_by_second")}),
              flush=True)
        if load["planned"] != meta["total_requests"] or not summary["profile_exact"]:
            raise RuntimeError("Generator did not match profile; artifacts saved for diagnosis")
        if not summary["drained"]:
            raise RuntimeError("Queue still contains events; artifacts saved for diagnosis")
        if not load["transport_errors"] and delta["accepted"] is not None \
                and delta["accepted"] != load["accepted_202"]:
            raise RuntimeError("Accepted counter mismatch")
        if not load["transport_errors"] and stored + (delta["lost"] or 0) + (delta["evicted"] or 0) != load["accepted_202"]:
            raise RuntimeError("Stored event balance mismatch")
    finally:
        logs = kubectl("-n", "load", "logs", name, check=False)
        (out / "load.log").write_text(logs.stdout + logs.stderr)
        kubectl("-n", "load", "delete", f"pod/{name}", f"configmap/{name}",
                "--ignore-not-found", "--wait=true", check=False)
        forward.terminate()
        forward.wait(timeout=10)


if __name__ == "__main__":
    main()
