"""Run independent pilot experiments sequentially on the same cluster."""
import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

PILOT = Path(__file__).resolve().parent
BASELINE = (
    "steps-wide", "latency-ladder", "front-saturation", "diurnal", "idle",
    "ramp-capacity", "spike-overload", "input-stop", "bursty-mixed",
    "overload-recovery", "long-steady",
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profiles", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--prefix", default="series1")
    parser.add_argument("--group", choices=("baseline", "repeats", "scale"), default="baseline")
    parser.add_argument("--only", nargs="+", choices=BASELINE)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,8}", args.prefix):
        parser.error("Use a short prefix with lowercase letters/digits/hyphens")

    if args.group == "baseline":
        jobs = [(name, 2, None, None, "") for name in (args.only or BASELINE)]
    elif args.group == "repeats":
        jobs = [(name, 2, None, None, f"-r{rep}")
                for name in ("steps-wide", "latency-ladder") for rep in (2, 3)]
    else:
        jobs = [(name, replicas, None, None, f"-n{replicas}")
                for name in ("steps-wide", "spike-overload") for replicas in (1, 4)]
        jobs += [("steps-wide", 2, 450, 4, "-scale"), ("overload-recovery", 2, 90, 4, "-scale")]

    args.out.mkdir(parents=True, exist_ok=True)
    index = args.out / f"{args.prefix}-{args.group}.json"
    status = {}
    if index.exists():
        status = json.loads(index.read_text())
    for name, replicas, at, target, suffix in jobs:
        run_id = f"{args.prefix}-{name}{suffix}"
        out = args.out / name / "stand" / run_id
        if status.get(run_id, {}).get("status") == "ok" and (out / "metrics.parquet").exists():
            continue
        if out.exists():
            raise SystemExit(f"Run directory already exists: {out}; choose a new prefix for a retry")
        command = [sys.executable, "-u", str(PILOT / "run_k8s.py"), str(args.profiles / name),
                   "--run-id", run_id, "--out", str(out), "--replicas", str(replicas)]
        if at is not None:
            command += ["--scale-at", str(at), "--scale-to", str(target)]
        print(f"Starting {run_id}", flush=True)
        status[run_id] = {"status": "running", "path": str(out)}
        index.write_text(json.dumps(status, indent=2) + "\n")
        result = subprocess.run(command)
        status[run_id]["status"] = "ok" if result.returncode == 0 else "failed"
        index.write_text(json.dumps(status, indent=2) + "\n")
        if result.returncode:
            raise SystemExit(result.returncode)


if __name__ == "__main__":
    main()
