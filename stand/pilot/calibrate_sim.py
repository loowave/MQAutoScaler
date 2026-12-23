"""Evaluate and calibrate mqsim against successful fixed two-replica stand runs."""

from __future__ import annotations

import argparse
import csv
import itertools
import json
import math
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from mqsim.compare import DEFAULT_METRICS, compare_records, score, to_rows
from mqsim.dataset import LongRecord, read_dataset
from mqsim.fit import ParameterKey, run_sim
from mqsim.run import apply_node_values, build_run, ticks_for
from mqsim.suite import _seedable_nodes

MIN_SECONDS = 30.0
DEFAULT_FACTORS = (0.4, 0.5, 0.7, 1.0, 1.15, 1.3, 1.5)


@dataclass(frozen=True)
class StandRun:
    profile: str
    role: str
    run_id: str
    path: Path
    records: tuple[LongRecord, ...]
    metadata: Mapping[str, object]


def _read_json(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return value


def _profile_metadata(profile_root: Path) -> dict[str, dict]:
    result = {}
    for path in sorted(profile_root.glob("*/meta.json")):
        try:
            data = _read_json(path)
        except ValueError:
            continue
        result[str(data.get("name", path.parent.name))] = data
    return result


def _run_role(run: Path, run_yaml: dict, meta: dict, profiles: Mapping[str, dict]) -> tuple[str, str] | None:
    name = str(run_yaml.get("profile", meta.get("profile", run_yaml.get("scenario", ""))))
    digest = str(run_yaml.get("profile_sha256", meta.get("profile_sha256", "")))
    profile = next((p for p, data in profiles.items() if digest and data.get("profile_sha256") == digest), None)
    if profile is None:
        profile = next((p for p in profiles if p == name or run.name.startswith(p + "-") or run.parent.name == p), None)
    if profile is None:
        return None
    role = str(run_yaml.get("role", meta.get("role", profiles[profile].get("role", "")))).lower()
    if role not in {"fit", "validation"}:
        return None
    return profile, role


def _successful(summary: Mapping[str, object]) -> bool:
    status = str(summary.get("status", summary.get("result", "success"))).lower()
    return (
        status in {"success", "succeeded", "ok", "complete", "completed"}
        and summary.get("error") is None
        and (status != "success" or "status" in summary or summary.get("profile_exact") is True)
        and summary.get("profile_exact", True) is True
        and summary.get("drained", True) is True
        and int(summary.get("transport_errors", 0) or 0) == 0
    )


def load_stand_runs(runs_root: Path, profile_root: Path) -> tuple[list[StandRun], list[str]]:
    """Load one eligible baseline per profile; return selected runs and skip notes."""
    profiles = _profile_metadata(profile_root)
    candidates: dict[str, list[StandRun]] = {}
    errors: list[str] = []
    for run_yaml_path in sorted(runs_root.glob("*/stand/*/run.yaml")):
        directory = run_yaml_path.parent
        try:
            import yaml

            run_yaml = yaml.safe_load(run_yaml_path.read_text(encoding="utf-8")) or {}
            if not isinstance(run_yaml, dict):
                raise ValueError("run.yaml must contain a mapping")
            meta = _read_json(directory / "meta.json")
            summary = _read_json(directory / "summary.json")
            if not _successful(summary):
                raise ValueError("summary does not indicate success")
            replicas = meta.get("initial_replicas", run_yaml.get("initial_replicas"))
            if replicas is None:
                replicas = meta.get("replicas", run_yaml.get("replicas"))
            if int(replicas) != 2:
                raise ValueError(f"expected fixed two-replica baseline, got {replicas!r}")
            if run_yaml.get("scale_at") is not None:
                raise ValueError("dynamic scaling run")
            identified = _run_role(directory, run_yaml, meta, profiles)
            if identified is None:
                raise ValueError("profile or fit/validation role could not be resolved")
            profile, role = identified
            data_path = directory / "metrics.parquet"
            records = read_dataset(data_path, backend="stand")
            warmup = max(MIN_SECONDS, float(meta.get("warmup_s", profiles[profile].get("warmup_s", 0))))
            records = [canonical_record(r) for r in records if r.t_offset_s >= warmup]
            if not records:
                raise ValueError(f"no stand metric points at or after t={warmup:g}s")
            candidates.setdefault(profile, []).append(StandRun(profile, role, directory.name, directory, tuple(records), meta))
        except (OSError, ValueError, TypeError, ImportError) as exc:
            errors.append(f"{directory}: {exc}")
    selected = choose_one_per_profile(run for group in candidates.values() for run in group)
    for profile, runs in sorted(candidates.items()):
        if len(runs) > 1:
            chosen = next(run for run in selected if run.profile == profile)
            errors.append(f"{profile}: selected {chosen.run_id}; ignored {len(runs) - 1} duplicate baseline(s)")
    return selected, errors


def canonical_record(record: LongRecord) -> LongRecord:
    # The stand instruments DB operations at the calling service; mqsim at the sink.
    labels = record.label_dict()
    if record.metric == "mq:db_operations:rate30s" and labels.get("db") == "postgres" \
            and labels.get("op") == "write_result" and labels.get("service") == "enricher":
        labels["service"] = "postgres"
        return replace(record, labels=tuple(sorted(labels.items())))
    return record


def split_roles(runs: Iterable[StandRun]) -> tuple[list[StandRun], list[StandRun]]:
    items = list(runs)
    return ([run for run in items if run.role == "fit"], [run for run in items if run.role == "validation"])


def choose_one_per_profile(runs: Iterable[StandRun]) -> list[StandRun]:
    grouped: dict[str, list[StandRun]] = {}
    for run in runs:
        grouped.setdefault(run.profile, []).append(run)
    return [sorted(group, key=lambda item: item.run_id)[0] for _, group in sorted(grouped.items())]


def merge_records(runs: Iterable[StandRun]) -> list[LongRecord]:
    """Merge run records while preserving profile time offsets and labels."""
    return [record for run in runs for record in run.records]


def _config_for(profile_dir: Path, graph: Path):
    config = build_run(graph, dataset=profile_dir).config
    # Match the seed of the uncalibrated pilot-baseline suite.
    return apply_node_values(config, {(node, "seed"): 1 for node in _seedable_nodes(config)})


def _search_space(config, metric_names: set[str], factors: Sequence[float]):
    parameters: dict[ParameterKey, tuple[float, ...]] = {}
    kafka = config.nodes.get("kafka")
    if kafka and isinstance(kafka.params.get("read_capacity_per_tick"), (int, float)):
        current = float(kafka.params["read_capacity_per_tick"])
        parameters[("kafka", "read_capacity_per_tick")] = tuple(sorted({max(1.0, round(current * factor, 4)) for factor in factors}))
    if "mq:http_latency_seconds:p95" in metric_names:
        front = config.nodes.get("ingest")
        if front and isinstance(front.params.get("base_ms"), (int, float)):
            current = float(front.params["base_ms"])
            parameters[("ingest", "base_ms")] = tuple(sorted({max(0.1, round(current * factor, 4)) for factor in factors}))
    if "mq:load_failed:ratio_rate30s" in metric_names:
        front = config.nodes.get("ingest")
        if front and isinstance(front.params.get("capacity_per_instance_per_tick"), (int, float)):
            current = float(front.params["capacity_per_instance_per_tick"])
            parameters[("ingest", "capacity_per_instance_per_tick")] = tuple(
                sorted({max(1.0, round(current * factor, 4)) for factor in factors})
            )
    if "mq:kafka_produce_latency_seconds:p95" in metric_names:
        if kafka and isinstance(kafka.params.get("produce_base_ms"), (int, float)):
            current = float(kafka.params["produce_base_ms"])
            parameters[("kafka", "produce_base_ms")] = tuple(sorted({max(0.1, round(current * factor, 4)) for factor in factors}))
    return parameters


def _candidate_values(grids, limit: int):
    """Prioritize baseline and one-parameter changes within the evaluation cap."""
    baseline = tuple(grid[len(grid) // 2] for grid in grids)
    choices = [baseline]
    for index, grid in enumerate(grids):
        for value in grid:
            if value == baseline[index]:
                continue
            candidate = list(baseline)
            candidate[index] = value
            choices.append(tuple(candidate))
    for candidate in itertools.product(*grids):
        if candidate not in choices:
            choices.append(candidate)
    return choices[:limit]


def _ticks(config, run):
    return ticks_for(config, drain_seconds=float(run.metadata["suggested_drain_s"]))


def calibrate(
    runs: Sequence[StandRun], *, graph: Path, profiles_root: Path,
    factors: Sequence[float] = DEFAULT_FACTORS, max_candidates: int = 25,
    metrics: Sequence[str] = DEFAULT_METRICS,
):
    fit_runs, validation_runs = split_roles(runs)
    if not fit_runs:
        raise ValueError("no eligible fit-role stand runs")
    if not validation_runs:
        raise ValueError("no eligible validation-role stand runs")
    config = _config_for(profiles_root / fit_runs[0].profile, graph)
    observed = {record.metric for run in fit_runs for record in run.records}
    search = _search_space(config, observed, factors)
    keys = sorted(search)
    grids = [search[key] for key in keys]
    if max_candidates < 1:
        raise ValueError("max_candidates must be positive")
    candidates = _candidate_values(grids, max_candidates) if keys else [()]
    fit_scores = []
    for choice in candidates:
        values = dict(zip(keys, choice))
        results = []
        for run in fit_runs:
            profile_config = _config_for(profiles_root / run.profile, graph)
            ticks = _ticks(profile_config, run)
            simulated = run_sim(profile_config, values, ticks=ticks, run_id=f"cal-{run.profile}")
            report = compare_records(run.records, simulated, metrics=metrics)
            results.append(score(report))
        aggregate = sum(results) / len(results) if results and all(math.isfinite(x) for x in results) else math.inf
        fit_scores.append((aggregate, values))
    best_score, overrides = min(fit_scores, key=lambda item: item[0])
    if not math.isfinite(best_score):
        raise ValueError("no candidate produced a finite comparison score")
    return fit_runs, validation_runs, overrides, best_score


def _write_rows(path: Path, rows: list[dict]):
    if not rows:
        return
    columns = list(rows[0])
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--runs", type=Path)
    parser.add_argument("--profiles", type=Path)
    parser.add_argument("--graph", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--max-candidates", type=int, default=25)
    parser.add_argument("--factors", type=float, nargs="+", default=DEFAULT_FACTORS)
    args = parser.parse_args(argv)
    root = args.root.resolve()
    runs_root = (args.runs or root / "datasets/runs").resolve()
    profiles_root = (args.profiles or root / "datasets/profiles").resolve()
    graph = (args.graph or root / "simulator/examples/pilot").resolve()
    selected, errors = load_stand_runs(runs_root, profiles_root)
    fit_runs, validation_runs, overrides, train_score = calibrate(
        selected, graph=graph, profiles_root=profiles_root,
        factors=args.factors, max_candidates=args.max_candidates,
    )
    rows = []
    run_errors = []
    for run in [*fit_runs, *validation_runs]:
        try:
            config = _config_for(profiles_root / run.profile, graph)
            base_sim = run_sim(config, {}, ticks=_ticks(config, run), run_id=f"base-{run.profile}")
            tuned_sim = run_sim(config, overrides, ticks=_ticks(config, run), run_id=f"tuned-{run.profile}")
            for name, simulated in (("baseline", base_sim), ("calibrated", tuned_sim)):
                report = compare_records(run.records, simulated, metrics=DEFAULT_METRICS)
                report_rows = to_rows(report)
                if not report_rows:
                    run_errors.append(f"{run.profile}/{run.run_id}/{name}: no matched metric series")
                    report_rows = [{"metric": "", "labels": "", "points": 0, "mae": "", "rmse": "",
                                    "bias": "", "max_abs": "", "stand_mean": "", "sim_mean": ""}]
                for row in report_rows:
                    rows.append({"profile": run.profile, "role": run.role, "run_id": run.run_id,
                                 "evaluation": name, "score": score(report), **row})
        except (ValueError, OSError, RuntimeError) as exc:
            run_errors.append(f"{run.profile}/{run.run_id}: {exc}")
    args.out.parent.mkdir(parents=True, exist_ok=True)
    _write_rows(args.out, rows)
    result = json.dumps({"output": str(args.out), "overrides": {f"{n}.{p}": v for (n, p), v in overrides.items()},
                      "fit_profiles": [r.profile for r in fit_runs],
                      "validation_profiles": [r.profile for r in validation_runs],
                      "fit_runs": [r.run_id for r in fit_runs],
                      "validation_runs": [r.run_id for r in validation_runs],
                      "fit_score": train_score, "errors": [*errors, *run_errors]}, indent=2)
    args.out.with_suffix(".json").write_text(result + "\n")
    print(result)
    return int(bool(run_errors))


if __name__ == "__main__":
    raise SystemExit(main())
