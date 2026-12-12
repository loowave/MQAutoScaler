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
    ExperimentConfig,
    build_experiment,
    load_experiment,
)
from .dataset import LongRecord, samples_to_records, write_dataset
from .node import Node
from .observations import SeriesSample
from .prometheus import mq_series, prometheus_series
from .producer import ProfileProducer, TrafficProducer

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
    ) -> "Run":
        """Load YAML files and build a ready-to-advance run."""
        if not paths:
            raise ValueError("at least one YAML path is required")
        built = load_experiment(*paths, node_types=node_types)
        return cls(built, run_id=run_id, sources=paths)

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
