"""Run a suite of workload datasets on one service graph.

A suite spec is a small YAML file::

    scenario: steps-suite
    graph: examples/pilot
    profiles: ../datasets/profiles/*      # glob, directory, index.json or list
    role: fit                            # optional filter: fit | validation
    seeds: [1, 2, 3]                     # optional; omitted means one unseeded run
    overrides: fits/pilot-v1.json        # optional fitted node params
    out: ../datasets/runs
    dashboard: false
    workers: 4                           # optional parallel process count

Paths in a spec are resolved relative to the spec file's directory (falling
back to the current working directory).  Each run is written to
``<out>/<scenario>/sim/<run_id>/`` with ``metrics.csv``,
``metrics.manifest.json``, ``run.yaml`` and ``summary.json`` (plus
``dashboard.png`` when requested).  Runs whose config and profile hashes
already match an existing manifest are skipped.  A ``<out>/index.csv`` with
one row per run is written after the suite.
"""

from __future__ import annotations

import csv
import glob
import hashlib
import inspect
import json
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

import yaml

from .config import ExperimentConfig, load_config
from .prometheus import mq_series
from .registry import registered_node_types
from .run import (
    DEFAULT_DRAIN_SECONDS,
    _graph_paths,
    build_run,
    config_sha256,
    load_dataset_spec,
    planned_ticks,
)


@dataclass(frozen=True)
class SuitePlan:
    spec_path: Path
    scenario: str
    graph: Path
    profiles: tuple[Path, ...]
    seeds: tuple[int | None, ...]
    overrides: Mapping[tuple[str, str], float]
    out: Path
    dashboard: bool
    workers: int


def _resolve(base: Path, value: str | Path) -> Path:
    path = Path(value)
    if path.is_absolute():
        return path
    candidate = (base / path).resolve()
    if candidate.exists():
        return candidate
    fallback = Path(value).resolve()
    return fallback


def _profile_dir_ok(path: Path) -> bool:
    return (path / "meta.json").exists() and (path / "profile.csv").exists()


def _resolve_profiles(raw: Any, base: Path, role: str | None) -> tuple[Path, ...]:
    if raw is None:
        raise ValueError("suite spec needs a 'profiles' entry")
    values = raw if isinstance(raw, list) else [raw]
    found: list[Path] = []
    for value in values:
        text = str(value)
        if any(marker in text for marker in "*?["):
            matches = sorted(glob.glob(str(_resolve(base, text))))
            if not matches and not Path(text).is_absolute():
                matches = sorted(glob.glob(text))
            for match in matches:
                path = Path(match)
                if path.is_dir() and _profile_dir_ok(path):
                    found.append(path)
        else:
            path = _resolve(base, text)
            if path.name == "index.json" and path.is_file():
                index = json.loads(path.read_text(encoding="utf-8"))
                for item in index:
                    candidate = path.parent / str(item.get("name"))
                    if _profile_dir_ok(candidate):
                        found.append(candidate)
            elif path.is_dir() and _profile_dir_ok(path):
                found.append(path)
            elif path.is_dir():
                for child in sorted(path.iterdir()):
                    if child.is_dir() and _profile_dir_ok(child):
                        found.append(child)
            else:
                raise ValueError(f"profile path not found: {text}")
    unique = list(dict.fromkeys(found))
    if role:
        wanted = {role} if isinstance(role, str) else set(role)
        filtered = []
        for path in unique:
            meta = _read_meta(path)
            if meta.get("role") in wanted:
                filtered.append(path)
        unique = filtered
    if not unique:
        raise ValueError("suite spec selected no profiles")
    return tuple(unique)


def _read_meta(profile: Path) -> dict:
    meta_path = profile / "meta.json"
    if not meta_path.exists():
        return {}
    return json.loads(meta_path.read_text(encoding="utf-8"))


def _load_overrides(raw: Any, base: Path) -> dict[tuple[str, str], float]:
    if not raw:
        return {}
    path = _resolve(base, raw)
    if not path.exists():
        raise ValueError(f"overrides file not found: {raw}")
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if isinstance(data, dict) and "best" in data and isinstance(data["best"], dict):
        data = data["best"]
    if isinstance(data, dict) and "values" in data and isinstance(data["values"], dict):
        data = data["values"]
    if not isinstance(data, dict):
        raise ValueError(f"overrides file {path} must contain a mapping")
    overrides: dict[tuple[str, str], float] = {}
    for key, value in data.items():
        if "." not in str(key):
            raise ValueError(f"override key {key!r} must be 'node.param'")
        node, param = str(key).split(".", 1)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"override {key!r} must be numeric")
        overrides[(node, param)] = float(value)
    return overrides


def load_suite_plan(spec_path: str | Path, *, workers: int | None = None) -> SuitePlan:
    path = Path(spec_path).resolve()
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except OSError as exc:
        raise ValueError(f"cannot read suite spec {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ValueError(f"suite spec {path} must be a mapping")
    base = path.parent
    graph_raw = raw.get("graph")
    if not graph_raw:
        raise ValueError("suite spec needs a 'graph' entry")
    graph = _resolve(base, graph_raw)
    if not graph.exists():
        raise ValueError(f"graph path not found: {graph_raw}")
    seeds_raw = raw.get("seeds")
    if seeds_raw is None:
        seeds: tuple[int | None, ...] = (None,)
    else:
        if not isinstance(seeds_raw, list):
            seeds_raw = [seeds_raw]
        seeds = tuple(None if seed is None else int(seed) for seed in seeds_raw)
    scenario = str(raw.get("scenario") or path.stem)
    out = _resolve(base, raw.get("out", "../datasets/runs"))
    dashboard = bool(raw.get("dashboard", False))
    configured_workers = raw.get("workers")
    if workers is None:
        workers = int(configured_workers) if configured_workers else min(
            max(1, os.cpu_count() or 1), 8
        )
    if workers < 1:
        raise ValueError("workers must be at least 1")
    profiles = _resolve_profiles(raw.get("profiles"), base, raw.get("role"))
    overrides = _load_overrides(raw.get("overrides"), base)
    return SuitePlan(
        spec_path=path,
        scenario=scenario,
        graph=graph,
        profiles=profiles,
        seeds=seeds,
        overrides=overrides,
        out=out,
        dashboard=dashboard,
        workers=workers,
    )


def _graph_config_paths(graph: Path) -> tuple[Path, ...]:
    paths = _graph_paths(graph)
    return tuple(path for path in paths if path.name != "producers.yaml")


def _seedable_nodes(config: ExperimentConfig) -> tuple[str, ...]:
    factories = registered_node_types()
    nodes: list[str] = []
    for node_id, node_config in sorted(config.nodes.items()):
        factory = factories.get(node_config.type)
        if factory is None:
            continue
        try:
            parameters = inspect.signature(factory).parameters
        except (TypeError, ValueError):
            continue
        if "seed" in parameters:
            nodes.append(node_id)
    return tuple(nodes)


def _profile_hash(profile: Path) -> str:
    data = (profile / "profile.csv").read_bytes()
    return hashlib.sha256(data).hexdigest()


def _params_hash(overrides: Mapping[tuple[str, str], float]) -> str:
    payload = {
        f"{node}.{param}": value
        for (node, param), value in sorted(overrides.items())
    }
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _headline_metrics(run) -> dict[str, Any]:
    nodes: dict[str, dict[str, Any]] = {}
    for node_id, node in sorted(run.nodes.items()):
        entry: dict[str, Any] = {"accepted": int(node.usage.messages)}
        for attr, key in (
            ("backlog_messages", "backlog"),
            ("peak_backlog_messages", "peak_backlog"),
            ("drained_messages", "drained"),
            ("expired_messages", "expired"),
        ):
            if hasattr(node, attr):
                entry[key] = int(getattr(node, attr))
        nodes[node_id] = entry
    queues = [entry for entry in nodes.values() if "backlog" in entry]
    generated = sum(
        int(getattr(producer, "generated", 0))
        for producer in run.producers.values()
    )
    return {
        "nodes": nodes,
        "generated": generated,
        "accepted": sum(entry["accepted"] for entry in nodes.values()),
        "kafka_accepted": nodes.get("kafka", {}).get("accepted"),
        "kafka_drained": nodes.get("kafka", {}).get("drained"),
        "kafka_expired": nodes.get("kafka", {}).get("expired"),
        "postgres_written": nodes.get("postgres", {}).get("accepted"),
        "peak_backlog": sum(entry.get("peak_backlog", 0) for entry in queues),
        "final_backlog": sum(entry.get("backlog", 0) for entry in queues),
        "drained": sum(entry.get("drained", 0) for entry in queues),
        "expired": sum(entry.get("expired", 0) for entry in queues),
    }


def _execute_job(job: dict[str, Any]) -> dict[str, Any]:
    graph_paths = tuple(Path(path) for path in job["graph"])
    profile = Path(job["profile"])
    meta = job["profile_meta"]
    overrides = {
        tuple(key): value for key, value in job["overrides"].items()
    }
    run_id = job["run_id"]
    run_dir = Path(job["out"]) / job["scenario"] / "sim" / run_id
    run = build_run(
        graph_paths,
        dataset=profile,
        overrides=overrides,
        run_id=run_id,
    )
    graph_config_hash = config_sha256(run.config)
    dataset_spec = load_dataset_spec(profile)
    profile_hashes = (
        {str(dataset_spec.profile_path): _profile_hash(profile)}
        if dataset_spec is not None
        else {}
    )
    manifest_path = run_dir / "metrics.manifest.json"
    base_row = {
        "profile": meta.get("name", profile.name),
        "role": meta.get("role", ""),
        "scenario": job["scenario"],
        "run_id": run_id,
        "seed": "" if job["seed"] is None else job["seed"],
        "graph_sha256": job["graph_sha256"],
        "config_sha256": graph_config_hash,
        "profile_sha256": meta.get("profile_sha256", _profile_hash(profile)),
        "params_sha256": job["params_sha256"],
        "output_dir": str(run_dir),
    }
    if manifest_path.exists():
        try:
            existing = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            existing = {}
        if (
            existing.get("config_sha256") == graph_config_hash
            and existing.get("profile_sha256") == profile_hashes
        ):
            summary_path = run_dir / "summary.json"
            if summary_path.exists():
                summary = json.loads(summary_path.read_text(encoding="utf-8"))
            else:
                summary = {}
            return {
                **base_row,
                "status": "skipped",
                "ticks": existing.get("ticks", ""),
                "points": existing.get("points", ""),
                "series": existing.get("series", ""),
                "generated": summary.get("generated", ""),
                "accepted": summary.get("accepted", ""),
                "written": summary.get("postgres_written", ""),
                "peak_backlog": summary.get("peak_backlog", ""),
                "final_backlog": summary.get("final_backlog", ""),
                "drained": summary.get("drained", ""),
                "expired": summary.get("expired", ""),
            }

    drain = meta.get("suggested_drain_s")
    drain_seconds = (
        float(drain) if drain is not None else DEFAULT_DRAIN_SECONDS
    )
    ticks = planned_ticks(run.built, drain_seconds=drain_seconds)
    run.advance(ticks)
    run_dir.mkdir(parents=True, exist_ok=True)
    export = run.export(run_dir / "metrics.csv", view="mq")
    dashboard_path = None
    if job["dashboard"]:
        dashboard_path = run.draw_dashboard(run_dir / "dashboard.png", title=run_id)
    metrics = _headline_metrics(run)
    summary = {
        "run_id": run_id,
        "backend": "sim",
        "profile": meta.get("name", profile.name),
        "role": meta.get("role", ""),
        "scenario": job["scenario"],
        "seed": job["seed"],
        "ticks": ticks,
        "load_s": meta.get("duration_s"),
        "drain_s": drain_seconds,
        **metrics,
        "points": export.points,
        "series": export.series,
        "dashboard": None if dashboard_path is None else str(dashboard_path),
    }
    (run_dir / "summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    run_yaml = {
        "run_id": run_id,
        "backend": "sim",
        "scenario": job["scenario"],
        "graph": [str(path) for path in graph_paths],
        "graph_sha256": job["graph_sha256"],
        "config_sha256": graph_config_hash,
        "profile": str(profile),
        "profile_name": meta.get("name", profile.name),
        "profile_sha256": meta.get("profile_sha256", _profile_hash(profile)),
        "role": meta.get("role", ""),
        "seed": job["seed"],
        "params_sha256": job["params_sha256"],
        "overrides": {
            f"{node}.{param}": value
            for (node, param), value in sorted(overrides.items())
        },
        "tick_s": run.manager.tick,
        "ticks": ticks,
        "load_s": meta.get("duration_s"),
        "drain_s": drain_seconds,
    }
    (run_dir / "run.yaml").write_text(
        yaml.safe_dump(run_yaml, sort_keys=True), encoding="utf-8"
    )
    return {
        **base_row,
        "status": "ran",
        "ticks": ticks,
        "points": export.points,
        "series": export.series,
        "generated": metrics["generated"],
        "accepted": metrics["accepted"],
        "written": metrics.get("postgres_written", ""),
        "peak_backlog": metrics["peak_backlog"],
        "final_backlog": metrics["final_backlog"],
        "drained": metrics["drained"],
        "expired": metrics["expired"],
    }


INDEX_COLUMNS = (
    "profile",
    "role",
    "scenario",
    "run_id",
    "seed",
    "status",
    "graph_sha256",
    "config_sha256",
    "profile_sha256",
    "params_sha256",
    "ticks",
    "points",
    "series",
    "generated",
    "accepted",
    "written",
    "peak_backlog",
    "final_backlog",
    "drained",
    "expired",
    "output_dir",
)


def run_suite(
    spec_path: str | Path,
    *,
    workers: int | None = None,
    serial: bool = False,
) -> dict[str, Any]:
    """Execute the suite described by ``spec_path`` and write index.csv."""
    plan = load_suite_plan(spec_path, workers=workers)
    graph_paths = _graph_config_paths(plan.graph)
    base_config = load_config(*graph_paths)
    graph_hash = config_sha256(base_config)
    seedable = _seedable_nodes(base_config)
    available_entrypoints = set(base_config.entrypoints)
    jobs: list[dict[str, Any]] = []
    for profile in plan.profiles:
        meta = _read_meta(profile)
        columns = meta.get("columns", [])
        missing = [c for c in columns if c not in available_entrypoints]
        if missing:
            raise ValueError(
                f"profile {profile.name} columns {missing} have no graph "
                f"entrypoints; available: {sorted(available_entrypoints)}"
            )
        for seed in plan.seeds:
            overrides = dict(plan.overrides)
            if seed is not None:
                for node_id in seedable:
                    overrides[(node_id, "seed")] = int(seed)
            run_id = (
                profile.name
                if seed is None
                else f"{profile.name}-s{seed}"
            )
            jobs.append(
                {
                    "graph": [str(path) for path in graph_paths],
                    "profile": str(profile),
                    "profile_meta": meta,
                    "run_id": run_id,
                    "scenario": plan.scenario,
                    "out": str(plan.out),
                    "seed": seed,
                    "overrides": overrides,
                    "params_sha256": _params_hash(overrides),
                    "graph_sha256": graph_hash,
                    "dashboard": plan.dashboard,
                }
            )
    if serial or plan.workers == 1 or len(jobs) <= 1:
        rows = [_execute_job(job) for job in jobs]
    else:
        with ProcessPoolExecutor(max_workers=min(plan.workers, len(jobs))) as pool:
            rows = list(pool.map(_execute_job, jobs))
    index_path = plan.out / "index.csv"
    index_path.parent.mkdir(parents=True, exist_ok=True)
    with index_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=INDEX_COLUMNS)
        writer.writeheader()
        for row in rows:
            writer.writerow({column: row.get(column, "") for column in INDEX_COLUMNS})
    return {
        "index": index_path,
        "rows": rows,
        "scenario": plan.scenario,
        "out": plan.out,
    }
