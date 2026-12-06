"""Fit simulator parameters to a stand run by coordinate search.

The fitter runs the simulator with candidate parameters, derives the same
``mq:*`` view the stand export contains, and scores it against the stand dataset
with :mod:`mqsim.compare`.  Search is a deterministic coordinate descent over
per-parameter value grids; every evaluation uses the same fixed profile and the
same random seeds, so results are reproducible.

Capacity parameters are derived from the measured processing time rather than
searched independently: a service running one request per ``s`` seconds on
``n`` instances admits ``n * tick / s`` requests per tick.  This keeps the
latency model and the admission limit consistent, which the queueing formula
assumes.
"""

from __future__ import annotations

import dataclasses
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

from .compare import DEFAULT_METRICS, ComparisonReport, compare_records, score
from .config import (
    ConfigError,
    ExperimentConfig,
    build_experiment,
    load_config,
)
from .dataset import LongRecord, read_dataset
from .run import Run, ticks_for

ParameterKey = tuple[str, str]


@dataclass(frozen=True)
class FitParameter:
    """One searched node parameter and the values to try."""

    node: str
    param: str
    values: tuple[float, ...]

    @property
    def key(self) -> ParameterKey:
        return (self.node, self.param)


@dataclass(frozen=True)
class DerivedParameter:
    """A node parameter computed from the searched values (e.g. capacity)."""

    node: str
    param: str
    derive: Callable[[Mapping[ParameterKey, float]], float]


@dataclass(frozen=True)
class SearchSpace:
    """The parameters the fitter searches and the values it derives from them."""

    parameters: tuple[FitParameter, ...]
    derived: tuple[DerivedParameter, ...] = ()


@dataclass(frozen=True)
class Evaluation:
    """One simulator run scored against the stand."""

    values: Mapping[ParameterKey, float]
    score: float
    comparisons: int
    report: ComparisonReport | None = None


@dataclass(frozen=True)
class FitResult:
    """Best parameters found and every evaluation in search order."""

    best: Evaluation
    history: tuple[Evaluation, ...]


# ---------------------------------------------------------------------------
# Running and scoring a parameter set
# ---------------------------------------------------------------------------


def _coerce(declared, value: float):
    """Keep the declared type: integer node params stay integers."""
    if isinstance(declared, bool):
        return bool(value)
    if isinstance(declared, int):
        return int(round(value))
    return float(value)


def apply_values(
    config: ExperimentConfig, values: Mapping[ParameterKey, float]
) -> ExperimentConfig:
    """Return a copy of ``config`` with node params replaced."""
    nodes = dict(config.nodes)
    for (node_id, param), value in values.items():
        if node_id not in nodes:
            raise ConfigError(f"fit parameter refers to unknown node {node_id!r}")
        node_config = nodes[node_id]
        params = dict(node_config.params)
        params[param] = _coerce(params.get(param), value)
        nodes[node_id] = dataclasses.replace(node_config, params=params)
    return dataclasses.replace(config, nodes=nodes)


def materialize_values(
    space: SearchSpace, primary: Mapping[ParameterKey, float]
) -> dict[ParameterKey, float]:
    """Primary values plus every derived parameter."""
    values = dict(primary)
    for derived in space.derived:
        values[(derived.node, derived.param)] = derived.derive(primary)
    return values


def run_sim(
    config: ExperimentConfig,
    values: Mapping[ParameterKey, float],
    *,
    ticks: int,
    run_id: str = "sim",
) -> list[LongRecord]:
    """Build and run an experiment, then export its ``mq:*`` records."""
    run = Run(build_experiment(apply_values(config, values)), run_id=run_id)
    run.advance(ticks)
    return run.records()


def evaluate(
    config: ExperimentConfig,
    stand: Sequence[LongRecord],
    values: Mapping[ParameterKey, float],
    *,
    ticks: int,
    metrics: Iterable[str] | None = DEFAULT_METRICS,
    weights: Mapping[str, float] | None = None,
) -> Evaluation:
    """Run the simulator with ``values`` and score it against ``stand``."""
    try:
        sim = run_sim(config, values, ticks=ticks)
    except (ConfigError, ValueError) as exc:
        del exc
        return Evaluation(values=dict(values), score=math.inf, comparisons=0)
    report = compare_records(stand, sim, metrics=metrics)
    return Evaluation(
        values=dict(values),
        score=score(report, weights=weights),
        comparisons=len(report.comparisons),
        report=report,
    )


# ---------------------------------------------------------------------------
# Search
# ---------------------------------------------------------------------------


def _initial_values(
    config: ExperimentConfig, space: SearchSpace
) -> dict[ParameterKey, float]:
    values: dict[ParameterKey, float] = {}
    for parameter in space.parameters:
        node_config = config.nodes.get(parameter.node)
        declared = node_config.params.get(parameter.param) if node_config else None
        if isinstance(declared, (int, float)) and not isinstance(declared, bool):
            values[parameter.key] = float(declared)
        else:
            values[parameter.key] = float(parameter.values[len(parameter.values) // 2])
    return values


def fit(
    config: ExperimentConfig,
    stand: Sequence[LongRecord],
    space: SearchSpace,
    *,
    ticks: int,
    metrics: Iterable[str] | None = DEFAULT_METRICS,
    weights: Mapping[str, float] | None = None,
    rounds: int = 2,
    min_improvement: float = 1e-9,
    on_evaluation: Callable[[Evaluation], None] | None = None,
) -> FitResult:
    """Coordinate descent over the search space; returns the best evaluation."""
    if ticks < 1:
        raise ValueError("ticks must be positive")
    history: list[Evaluation] = []

    def evaluate_values(primary: Mapping[ParameterKey, float]) -> Evaluation:
        values = materialize_values(space, primary)
        result = evaluate(
            config, stand, values, ticks=ticks, metrics=metrics, weights=weights
        )
        history.append(result)
        if on_evaluation is not None:
            on_evaluation(result)
        return result

    current = _initial_values(config, space)
    current_evaluation = evaluate_values(current)

    for _ in range(max(0, rounds)):
        improved = False
        for parameter in space.parameters:
            best_value = current[parameter.key]
            best_evaluation = current_evaluation
            for candidate in parameter.values:
                if float(candidate) == float(best_value):
                    continue
                trial = dict(current)
                trial[parameter.key] = float(candidate)
                evaluation = evaluate_values(trial)
                if evaluation.score < best_evaluation.score - min_improvement:
                    best_value = float(candidate)
                    best_evaluation = evaluation
            if float(best_value) != float(current[parameter.key]):
                current[parameter.key] = best_value
                current_evaluation = best_evaluation
                improved = True
        if not improved:
            break

    return FitResult(best=current_evaluation, history=tuple(history))


# ---------------------------------------------------------------------------
# Pilot defaults
# ---------------------------------------------------------------------------


SERVICE_TYPES = ("http", "service", "consumer", "worker")
DATABASE_TYPES = ("postgres", "database")

BASE_MS_GRID = (1.0, 2.0, 5.0, 10.0, 20.0, 50.0)
QUEUE_COEFFICIENT_GRID = (0.5, 1.0, 2.0, 4.0)
READ_CAPACITY_GRID = (100.0, 200.0, 500.0, 1000.0)
PRODUCE_BASE_GRID = (0.5, 1.0, 2.0, 5.0)
PRODUCE_COEFFICIENT_GRID = (1.0, 2.0, 4.0, 8.0)


def _capacity_for(node: str, instances: int, tick: float, *, per_instance: bool):
    def derive(values: Mapping[ParameterKey, float]) -> float:
        base_ms = values.get((node, "base_ms"), 0.0)
        if base_ms <= 0:
            return float(instances)
        total = instances * 1000.0 * tick / base_ms
        return total / instances if per_instance else total

    return derive


def pilot_space(config: ExperimentConfig) -> SearchSpace:
    """A default search space for the pilot topology.

    Every service-like node gets ``base_ms`` and ``queue_coefficient``; its
    admission capacity is derived from ``base_ms`` and the instance count.  The
    broker gets its produce-latency parameters and read capacity.
    """
    tick = config.manager.tick
    parameters: list[FitParameter] = []
    derived: list[DerivedParameter] = []
    for node_id, node_config in sorted(config.nodes.items()):
        instances = node_config.resources.instances
        if node_config.type in SERVICE_TYPES:
            parameters.append(FitParameter(node_id, "base_ms", BASE_MS_GRID))
            parameters.append(
                FitParameter(node_id, "queue_coefficient", QUEUE_COEFFICIENT_GRID)
            )
            derived.append(
                DerivedParameter(
                    node_id,
                    "capacity_per_instance_per_tick",
                    _capacity_for(node_id, instances, tick, per_instance=True),
                )
            )
        elif node_config.type in DATABASE_TYPES:
            parameters.append(FitParameter(node_id, "base_ms", BASE_MS_GRID))
            parameters.append(
                FitParameter(node_id, "queue_coefficient", QUEUE_COEFFICIENT_GRID)
            )
            derived.append(
                DerivedParameter(
                    node_id,
                    "capacity_per_tick",
                    _capacity_for(node_id, instances, tick, per_instance=False),
                )
            )
        elif node_config.type == "kafka":
            parameters.append(
                FitParameter(node_id, "produce_base_ms", PRODUCE_BASE_GRID)
            )
            parameters.append(
                FitParameter(
                    node_id, "produce_queue_coefficient", PRODUCE_COEFFICIENT_GRID
                )
            )
            parameters.append(
                FitParameter(node_id, "read_capacity_per_tick", READ_CAPACITY_GRID)
            )
    return SearchSpace(tuple(parameters), tuple(derived))


def fit_files(
    config_paths: Sequence[str | Path],
    stand_path: str | Path,
    *,
    space: SearchSpace | None = None,
    ticks: int | None = None,
    metrics: Iterable[str] | None = DEFAULT_METRICS,
    weights: Mapping[str, float] | None = None,
    rounds: int = 2,
    on_evaluation: Callable[[Evaluation], None] | None = None,
) -> FitResult:
    """Load a YAML configuration and a stand dataset, then fit."""
    config = load_config(*config_paths)
    stand = read_dataset(stand_path, backend="stand")
    search = pilot_space(config) if space is None else space
    horizon = ticks_for(config) if ticks is None else ticks
    return fit(
        config,
        stand,
        search,
        ticks=horizon,
        metrics=metrics,
        weights=weights,
        rounds=rounds,
        on_evaluation=on_evaluation,
    )
