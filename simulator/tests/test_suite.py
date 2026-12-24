"""Dataset entrypoint binding and the suite runner."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest
import yaml

from mqsim import ConfigError, run_experiment
from mqsim.cli import main
from mqsim.suite import run_suite


PILOT_DIR = Path(__file__).resolve().parents[1] / "examples" / "pilot"


def write_profile_dataset(root: Path, *, name: str = "tiny", count: int = 10) -> Path:
    dataset = root / name
    dataset.mkdir(parents=True)
    (dataset / "profile.csv").write_text("".join(f"{count}\n" for _ in range(3)))
    (dataset / "meta.json").write_text(
        json.dumps(
            {
                "name": name,
                "columns": ["publish"],
                "tick_s": 1.0,
                "suggested_drain_s": 2,
                "batch_size": 5,
                "bytes_per_message": 256,
                "role": "fit",
                "duration_s": 3,
            }
        )
    )
    return dataset


def test_dataset_columns_bind_to_graph_entrypoints(tmp_path):
    dataset = write_profile_dataset(tmp_path)

    result = run_experiment(PILOT_DIR, dataset=dataset, ticks=2, run_id="bind")

    assert result.run.producer("load").generated == 20
    assert result.run.config.entrypoints["publish"].node == "ingest"


def test_missing_graph_entrypoint_fails_loudly(tmp_path):
    dataset = tmp_path / "bad"
    dataset.mkdir()
    (dataset / "profile.csv").write_text("10\n")
    (dataset / "meta.json").write_text(
        json.dumps({"name": "bad", "columns": ["unknown"], "tick_s": 1.0})
    )

    with pytest.raises(ConfigError, match="no matching graph entrypoints"):
        run_experiment(PILOT_DIR, dataset=dataset, ticks=1)


def test_suite_runs_profiles_writes_contract_and_skips_unchanged(tmp_path):
    profiles_root = tmp_path / "profiles"
    write_profile_dataset(profiles_root, name="tiny-a")
    write_profile_dataset(profiles_root, name="tiny-b")
    out = tmp_path / "runs"
    spec = tmp_path / "suite.yaml"
    spec.write_text(
        yaml.safe_dump(
            {
                "scenario": "test-suite",
                "graph": str(PILOT_DIR),
                "profiles": str(profiles_root / "*"),
                "role": "fit",
                "seeds": [1],
                "out": str(out),
                "workers": 1,
            }
        )
    )

    first = run_suite(spec, workers=1)
    assert {row["status"] for row in first["rows"]} == {"ran"}
    run_dir = out / "test-suite" / "sim" / "tiny-a-s1"
    assert (run_dir / "metrics.csv").exists()
    assert (run_dir / "metrics.manifest.json").exists()
    assert (run_dir / "run.yaml").exists()
    assert (run_dir / "summary.json").exists()
    summary = json.loads((run_dir / "summary.json").read_text())
    assert summary["profile"] == "tiny-a"
    assert summary["seed"] == 1
    assert summary["generated"] == 30
    assert (out / "index.csv").exists()

    second = run_suite(spec, workers=1)
    assert {row["status"] for row in second["rows"]} == {"skipped"}

    with (out / "index.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 2
    assert {row["profile"] for row in rows} == {"tiny-a", "tiny-b"}
    assert {row["status"] for row in rows} == {"skipped"}


def test_cli_suite_command(tmp_path, capsys):
    profile = write_profile_dataset(tmp_path / "profiles", name="tiny")
    out = tmp_path / "runs"
    spec = tmp_path / "suite.yaml"
    spec.write_text(
        yaml.safe_dump(
            {
                "scenario": "cli-suite",
                "graph": str(PILOT_DIR),
                "profiles": str(profile),
                "out": str(out),
                "workers": 1,
            }
        )
    )

    code = main(["suite", str(spec)])

    assert code == 0
    assert "1 ran, 0 skipped" in capsys.readouterr().out
    assert (out / "index.csv").exists()
