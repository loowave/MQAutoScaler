"""The experiment runner: build, advance, export and describe a run.

``Run`` is the high-level façade used by the CLI, the example scripts and the
fitter.  It owns one built experiment, knows how long a profile-driven run
should last, and exports the long-format dataset together with a manifest that
records what produced it (configuration hash, profile hashes, git commit,
seeds, tick count).
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from .config import (
    BuiltExperiment,
    ConfigError,
    ExperimentConfig,
    ProducerConfig,
    ProfileConfig,
    build_experiment,
    load_config,
    load_experiment,
)
from .dashboard import draw_dashboard
from .dataset import LongRecord, samples_to_records, write_dataset
from .node import Node
from .observations import SeriesSample
from .producer import ProfileProducer, ProducerTarget, TrafficProducer
from .profile import ProfileColumn
from .prometheus import mq_series, prometheus_series

VIEWS = ("mq", "raw")
DEFAULT_DRAIN_SECONDS = 30.0
# A rate producer without ``stop`` runs for this many simulated seconds.
_RATE_HORIZON_SECONDS = 60.0


def planned_ticks(
    built: BuiltExperiment, *, drain_seconds: float = DEFAULT_DRAIN_SECONDS
) -> int:
    """Ticks needed to replay the configured workload plus a drain window."""
    tick = built.manager.tick
    end = built.manager.start
    for producer in built.producers.values():
        if isinstance(producer, ProfileProducer) and producer.stop is not None:
            end = max(end, producer.stop)
        elif getattr(producer, "stop", None) is not None:
            end = max(end, producer.stop)
        else:
            end = max(end, built.manager.start + _RATE_HORIZON_SECONDS)
    horizon = max(0.0, end - built.manager.start) + max(0.0, drain_seconds)
    return max(1, int(math.ceil(horizon / tick)))


def apply_node_values(
    config: ExperimentConfig,
    values: Mapping[tuple[str, str], float],
) -> ExperimentConfig:
    """Return a copy of ``config`` with node params replaced."""
    nodes = dict(config.nodes)
    for (node_id, param), value in values.items():
        if node_id not in nodes:
            raise ConfigError(f"fit parameter refers to unknown node {node_id!r}")
        node_config = nodes[node_id]
        params = dict(node_config.params)
        declared = params.get(param)
        if isinstance(declared, bool):
            coerced = bool(value)
        elif isinstance(declared, int):
            coerced = int(round(value))
        elif declared is None and isinstance(value, int) and not isinstance(value, bool):
            coerced = int(value)
        else:
            coerced = float(value)
        params[param] = coerced
        nodes[node_id] = dataclasses.replace(node_config, params=params)
    return dataclasses.replace(config, nodes=nodes)


def dataset_config_paths(path: str | Path) -> tuple[Path, ...]:
    """Resolve a legacy workload dataset path to YAML config paths.

    A dataset directory with ``meta.json`` and ``profile.csv`` is resolved via
    graph ``entrypoints`` instead; this helper remains for ``producers.yaml``
    workload files and directories.
    """
    source = Path(path)
    if source.is_dir():
        producer = source / "producers.yaml"
        if not producer.exists():
            raise ValueError(
                f"dataset directory {source} has no producers.yaml"
            )
        return (producer,)
    if not source.exists():
        raise ValueError(f"dataset path does not exist: {source}")
    return (source,)


@dataclass(frozen=True)
class DatasetSpec:
    """Metadata of a profile dataset independent of any service graph."""

    path: Path
    profile_path: Path
    name: str
    columns: tuple[str, ...]
    tick_s: float | None = None
    drain_seconds: float | None = None
    batch_size: int = 10
    bytes_per_message: int = 512


def load_dataset_spec(path: str | Path) -> DatasetSpec | None:
    """Read a dataset directory with ``meta.json`` + ``profile.csv``.

    Returns ``None`` for a legacy workload YAML file or a directory containing
    only ``producers.yaml``.
    """
    source = Path(path)
    if not source.exists():
        raise ValueError(f"dataset path does not exist: {source}")
    if not source.is_dir():
        return None
    meta_path = source / "meta.json"
    profile_path = source / "profile.csv"
    if not meta_path.exists() or not profile_path.exists():
        if (source / "producers.yaml").exists():
            return None
        raise ValueError(
            f"dataset directory {source} needs meta.json and profile.csv "
            "(or a legacy producers.yaml)"
        )
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read dataset metadata {meta_path}: {exc}") from None
    raw_columns = meta.get("columns")
    if not isinstance(raw_columns, list) or not raw_columns:
        raise ValueError(
            f"{meta_path}: columns must be a non-empty list of endpoint names"
        )
    columns = tuple(str(column) for column in raw_columns)
    tick = meta.get("tick_s")
    drain = meta.get("suggested_drain_s")
    return DatasetSpec(
        path=source,
        profile_path=profile_path,
        name=str(meta.get("name", source.name)),
        columns=columns,
        tick_s=None if tick is None else float(tick),
        drain_seconds=None if drain is None else float(drain),
        batch_size=int(meta.get("batch_size", 10)),
        bytes_per_message=int(meta.get("bytes_per_message", 512)),
    )


def _dataset_producer_config(
    config: ExperimentConfig, spec: DatasetSpec
) -> ProducerConfig:
    profile_columns: list[ProfileColumn] = []
    targets: list[ProducerTarget] = []
    missing: list[str] = []
    for name in spec.columns:
        entrypoint = config.entrypoints.get(name)
        if entrypoint is None:
            missing.append(name)
            continue
        profile_columns.append(
            ProfileColumn(name, entrypoint.node, entrypoint.interaction)
        )
        targets.append(ProducerTarget(entrypoint.node, entrypoint.interaction))
    if missing:
        available = ", ".join(sorted(config.entrypoints)) or "<none>"
        raise ConfigError(
            f"dataset columns {missing} have no matching graph entrypoints; "
            f"available entrypoints: {available}"
        )
    return ProducerConfig(
        id="load",
        targets=tuple(targets),
        batch_size=spec.batch_size,
        bytes_per_message=spec.bytes_per_message,
        profile=ProfileConfig(
            path=str(spec.profile_path), columns=tuple(profile_columns)
        ),
    )


def ticks_for(
    config: ExperimentConfig, *, drain_seconds: float = DEFAULT_DRAIN_SECONDS
) -> int:
    """Ticks needed to replay a profile-driven run plus a drain window."""
    return planned_ticks(
        build_experiment(config), drain_seconds=drain_seconds
    )


def config_sha256(config: ExperimentConfig) -> str:
    """Deterministic digest of the resolved configuration."""
    payload = dataclasses.asdict(config)
    text = json.dumps(payload, default=str, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _profile_hashes(config: ExperimentConfig) -> dict[str, str]:
    hashes: dict[str, str] = {}
    for producer in config.producers:
        if producer.profile is None:
            continue
        path = Path(producer.profile.path)
        try:
            data = path.read_bytes()
        except OSError:
            continue
        hashes[str(path)] = hashlib.sha256(data).hexdigest()
    return hashes


def _git_commit(sources: Sequence[Path]) -> str | None:
    cwd = sources[0].resolve().parent if sources else Path.cwd()
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    return completed.stdout.strip() or None


@dataclass(frozen=True)
class RunManifest:
    """Everything needed to reproduce one exported dataset."""

    run_id: str
    backend: str
    view: str
    config_paths: tuple[str, ...]
    config_sha256: str
    profile_sha256: Mapping[str, str]
    git_commit: str | None
    tick: float
    start: float
    ticks: int
    simulated_seconds: float
    seeds: Mapping[str, int]
    series: int
    points: int
    created_at: str

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)


@dataclass(frozen=True)
class ExportResult:
    """Paths and counts produced by :meth:`Run.export`."""

    dataset: Path
    manifest_path: Path | None
    points: int
    series: int


class Run:
    """One built experiment plus the bookkeeping around it."""

    def __init__(
        self,
        built: BuiltExperiment,
        *,
        run_id: str = "sim",
        sources: Iterable[str | Path] = (),
    ) -> None:
        if not run_id:
            raise ValueError("run_id must be non-empty")
        self.built = built
        self.run_id = run_id
        self.sources = tuple(Path(path) for path in sources)

    # -- construction --------------------------------------------------

    @classmethod
    def from_yaml(
        cls,
        *paths: str | Path,
        node_types: Mapping[str, object] | None = None,
        run_id: str = "sim",
        dataset: str | Path | None = None,
    ) -> "Run":
        """Load graph config and an optional workload dataset, then build."""
        resolved = tuple(Path(path) for path in paths)
        if not resolved:
            raise ValueError("at least one YAML path or a dataset is required")
        if dataset is not None:
            built, sources, _ = _build_for_run(
                resolved,
                dataset=dataset,
                node_types=node_types,
                overrides=None,
            )
            return cls(built, run_id=run_id, sources=sources)
        built = load_experiment(*resolved, node_types=node_types)
        return cls(built, run_id=run_id, sources=resolved)

    @classmethod
    def from_config(
        cls,
        config: ExperimentConfig,
        *,
        node_types: Mapping[str, object] | None = None,
        run_id: str = "sim",
    ) -> "Run":
        """Build a run from an already-parsed configuration."""
        return cls(
            build_experiment(config, node_types=node_types), run_id=run_id
        )

    # -- state ---------------------------------------------------------

    @property
    def manager(self):
        return self.built.manager

    @property
    def nodes(self) -> Mapping[str, Node]:
        return self.built.nodes

    @property
    def producers(self) -> Mapping[str, TrafficProducer]:
        return self.built.producers

    @property
    def config(self) -> ExperimentConfig:
        return self.built.config

    @property
    def now(self) -> float:
        return self.manager.now

    @property
    def ticks_executed(self) -> int:
        return len(self.manager.tick_times)

    def node(self, node_id: str) -> Node:
        return self.built.node(node_id)

    def producer(self, producer_id: str) -> TrafficProducer:
        return self.built.producer(producer_id)

    # -- advancing -----------------------------------------------------

    def advance(self, ticks: int) -> None:
        self.manager.run(ticks)

    def planned_ticks(
        self, *, drain_seconds: float = DEFAULT_DRAIN_SECONDS
    ) -> int:
        return planned_ticks(self.built, drain_seconds=drain_seconds)

    def run_to_end(
        self,
        *,
        ticks: int | None = None,
        drain_seconds: float = DEFAULT_DRAIN_SECONDS,
    ) -> int:
        """Run the planned horizon (or ``ticks``) and return the tick count."""
        count = self.planned_ticks(drain_seconds=drain_seconds) if ticks is None else ticks
        self.advance(count)
        return count

    # -- export --------------------------------------------------------

    def series(self, view: str = "mq") -> list[SeriesSample]:
        """The ``mq:*`` recording-rule view or the raw Prometheus view."""
        if view == "mq":
            return mq_series(self.manager)
        if view == "raw":
            return prometheus_series(self.manager)
        raise ValueError(f"view must be one of {VIEWS}, got {view!r}")

    def records(self, view: str = "mq", *, backend: str = "sim") -> list[LongRecord]:
        return samples_to_records(
            self.series(view), run_id=self.run_id, backend=backend
        )

    def manifest(
        self, view: str = "mq", *, samples: Sequence[SeriesSample] | None = None
    ) -> RunManifest:
        if view not in VIEWS:
            raise ValueError(f"view must be one of {VIEWS}, got {view!r}")
        samples = self.series(view) if samples is None else list(samples)
        config = self.config
        return RunManifest(
            run_id=self.run_id,
            backend="sim",
            view=view,
            config_paths=tuple(str(path) for path in self.sources),
            config_sha256=config_sha256(config),
            profile_sha256=_profile_hashes(config),
            git_commit=_git_commit(self.sources),
            tick=self.manager.tick,
            start=self.manager.start,
            ticks=self.ticks_executed,
            simulated_seconds=self.manager.now - self.manager.start,
            seeds={
                node_id: int(node.params.get("seed", 0))
                for node_id, node in sorted(config.nodes.items())
            },
            series=len({(sample.name, sample.labels) for sample in samples}),
            points=len(samples),
            created_at=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        )

    def export(
        self,
        path: str | Path,
        *,
        view: str = "mq",
        write_manifest: bool = True,
    ) -> ExportResult:
        """Write the dataset and, next to it, a reproducible run manifest."""
        samples = self.series(view)
        records = samples_to_records(samples, run_id=self.run_id, backend="sim")
        target = write_dataset(path, records)
        manifest_path: Path | None = None
        info = self.manifest(view, samples=samples)
        if write_manifest:
            manifest_path = target.with_name(f"{target.stem}.manifest.json")
            manifest_path.write_text(
                json.dumps(info.to_dict(), indent=2, sort_keys=True) + "\n",
                encoding="utf-8",
            )
        return ExportResult(
            dataset=target,
            manifest_path=manifest_path,
            points=len(records),
            series=info.series,
        )

    def draw_dashboard(
        self, path: str | Path, *, title: str | None = None
    ) -> Path:
        """Draw an optional dashboard PNG for this finished run."""
        return draw_dashboard(self, path, title=title)


@dataclass(frozen=True)
class RunResult:
    """Outcome of :func:`run_experiment`, including optional written outputs."""

    run: Run
    ticks: int
    export: ExportResult | None = None
    raw_export: ExportResult | None = None
    dashboard: Path | None = None

    @property
    def manager(self):
        return self.run.manager

    @property
    def nodes(self) -> Mapping[str, Node]:
        return self.run.nodes

    @property
    def producers(self) -> Mapping[str, TrafficProducer]:
        return self.run.producers

    def records(self, view: str = "mq", *, backend: str = "sim") -> list[LongRecord]:
        return self.run.records(view, backend=backend)

    def series(self, view: str = "mq") -> list[SeriesSample]:
        return self.run.series(view)


def _graph_paths(
    config: str | Path | Sequence[str | Path]
) -> tuple[Path, ...]:
    items = (config,) if isinstance(config, (str, Path)) else tuple(config)
    paths: list[Path] = []
    for item in items:
        source = Path(item)
        if source.is_dir():
            entries = sorted(source.glob("*.yaml"))
            if not entries:
                raise ValueError(f"no YAML files found in {source}")
            paths.extend(entries)
        else:
            paths.append(source)
    if not paths:
        raise ValueError("at least one graph config path is required")
    return tuple(paths)


def _build_for_run(
    config: str | Path | Sequence[str | Path] | ExperimentConfig | BuiltExperiment,
    *,
    dataset: str | Path | None,
    node_types: Mapping[str, object] | None,
    overrides: Mapping[tuple[str, str], float] | None,
) -> tuple[BuiltExperiment, tuple[Path, ...], DatasetSpec | None]:
    if isinstance(config, BuiltExperiment):
        if dataset is not None:
            raise ValueError(
                "dataset can only be passed with YAML graph config paths"
            )
        if not overrides:
            return config, (), None
        updated = apply_node_values(config.config, overrides)
        return build_experiment(updated, node_types=node_types), (), None
    if isinstance(config, ExperimentConfig):
        if dataset is not None:
            raise ValueError(
                "dataset can only be passed with YAML graph config paths"
            )
        updated = (
            apply_node_values(config, overrides) if overrides else config
        )
        return build_experiment(updated, node_types=node_types), (), None

    paths = _graph_paths(config)
    spec: DatasetSpec | None = None
    if dataset is not None:
        # A graph directory may carry a sample producers.yaml; a separate
        # dataset replaces it rather than running both workloads.
        paths = tuple(path for path in paths if path.name != "producers.yaml")
        spec = load_dataset_spec(dataset)
        if spec is not None:
            sources = paths + (spec.path,)
            parsed = load_config(*paths)
            if (
                spec.tick_s is not None
                and abs(spec.tick_s - parsed.manager.tick) > 1e-9
            ):
                raise ConfigError(
                    f"dataset tick_s={spec.tick_s} does not match graph "
                    f"manager.tick={parsed.manager.tick}"
                )
            producer = _dataset_producer_config(parsed, spec)
            parsed = dataclasses.replace(
                parsed, producers=parsed.producers + (producer,)
            )
            if overrides:
                parsed = apply_node_values(parsed, overrides)
            built = build_experiment(parsed, node_types=node_types)
            return built, sources, spec
        sources = paths + dataset_config_paths(dataset)
    else:
        sources = paths
    if overrides:
        parsed = load_config(*sources)
        updated = apply_node_values(parsed, overrides)
        built = build_experiment(updated, node_types=node_types)
    else:
        built = load_experiment(*sources, node_types=node_types)
    return built, sources, spec


def build_run(
    config: str | Path | Sequence[str | Path] | ExperimentConfig | BuiltExperiment,
    *,
    dataset: str | Path | None = None,
    node_types: Mapping[str, object] | None = None,
    overrides: Mapping[tuple[str, str], float] | None = None,
    run_id: str = "sim",
) -> Run:
    """Build a :class:`Run` without advancing it."""
    built, sources, _ = _build_for_run(
        config, dataset=dataset, node_types=node_types, overrides=overrides
    )
    return Run(built, run_id=run_id, sources=sources)


def run_experiment(
    config: str | Path | Sequence[str | Path] | ExperimentConfig | BuiltExperiment,
    *,
    dataset: str | Path | None = None,
    node_types: Mapping[str, object] | None = None,
    overrides: Mapping[tuple[str, str], float] | None = None,
    run_id: str = "sim",
    ticks: int | None = None,
    drain_seconds: float | None = None,
    view: str = "mq",
    out: str | Path | None = None,
    raw_out: str | Path | None = None,
    write_manifest: bool = True,
    dashboard: bool | str | Path = False,
    dashboard_title: str | None = None,
) -> RunResult:
    """Build, advance and optionally export/draw one run.

    This is the single entry point used by the CLI and the fitter.  The three
    independent inputs are the service graph ``config``, the optional workload
    ``dataset`` and the run options; export and dashboard outputs are optional.
    """
    built, sources, dataset_spec = _build_for_run(
        config, dataset=dataset, node_types=node_types, overrides=overrides
    )
    run = Run(built, run_id=run_id, sources=sources)
    if drain_seconds is None:
        drain_seconds = (
            dataset_spec.drain_seconds
            if dataset_spec is not None and dataset_spec.drain_seconds is not None
            else DEFAULT_DRAIN_SECONDS
        )
    tick_count = (
        planned_ticks(built, drain_seconds=drain_seconds)
        if ticks is None
        else ticks
    )
    run.advance(tick_count)

    export: ExportResult | None = None
    if out is not None:
        export = run.export(out, view=view, write_manifest=write_manifest)
    raw_export: ExportResult | None = None
    if raw_out is not None:
        raw_export = run.export(
            raw_out, view="raw", write_manifest=write_manifest
        )
    dashboard_path: Path | None = None
    if dashboard:
        if isinstance(dashboard, (str, Path)):
            dashboard_path = Path(dashboard)
        elif out is not None:
            dashboard_path = Path(out).with_name(
                f"{Path(out).stem}.dashboard.png"
            )
        else:
            dashboard_path = Path(f"{run_id}.dashboard.png")
        run.draw_dashboard(
            dashboard_path, title=dashboard_title or run_id
        )
    return RunResult(
        run=run,
        ticks=tick_count,
        export=export,
        raw_export=raw_export,
        dashboard=dashboard_path,
    )
