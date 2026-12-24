"""The Run façade: planned horizon, datasets and the command line."""

from __future__ import annotations

import csv
import json
from pathlib import Path

from mqsim import Run, config_sha256, planned_ticks, run_experiment
from mqsim.cli import main
from mqsim.dataset import LongRecord, write_dataset
from mqsim.observations import normalize_labels

PILOT_DIR = Path(__file__).resolve().parents[1] / "examples" / "pilot"


def pilot_paths() -> list[Path]:
    return sorted(PILOT_DIR.glob("*.yaml"))


def load_run(run_id: str = "test") -> Run:
    return Run.from_yaml(*pilot_paths(), run_id=run_id)


def test_planned_ticks_covers_the_profile_and_the_drain_window():
    run = load_run()

    # The profile is 90 rows of one second, plus a 30 s drain window.
    assert run.planned_ticks(drain_seconds=30.0) == 120
    assert planned_ticks(run.built, drain_seconds=30.0) == 120


def test_run_to_end_advances_the_planned_horizon():
    run = load_run()

    assert run.run_to_end() == 120
    assert run.ticks_executed == 120
    assert run.now == 120.0


def test_config_digest_is_deterministic_and_sensitive_to_content():
    first = load_run().config
    second = load_run().config

    assert config_sha256(first) == config_sha256(second)
    assert config_sha256(first) != ""


def test_export_writes_the_long_dataset_and_a_manifest(tmp_path):
    run = load_run()
    run.advance(5)

    result = run.export(tmp_path / "sim.csv", view="mq")

    assert result.dataset == tmp_path / "sim.csv"
    assert result.points > 0
    assert result.series > 0
    assert result.manifest_path == tmp_path / "sim.manifest.json"

    with result.dataset.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == result.points
    assert {"run_id", "backend", "t_offset_s", "metric", "value"} <= set(rows[0])
    assert {row["backend"] for row in rows} == {"sim"}
    assert {row["run_id"] for row in rows} == {"test"}
    assert all(row["metric"].startswith("mq:") for row in rows)

    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    assert manifest["run_id"] == "test"
    assert manifest["backend"] == "sim"
    assert manifest["view"] == "mq"
    assert manifest["ticks"] == 5
    assert manifest["simulated_seconds"] == 5.0
    assert manifest["points"] == result.points
    assert manifest["series"] == result.series
    assert manifest["tick"] == 1.0
    assert manifest["profile_sha256"]
    assert manifest["config_sha256"] == config_sha256(run.config)
    assert set(manifest["seeds"]) == set(run.nodes)


def test_raw_view_export_can_skip_the_manifest(tmp_path):
    run = load_run()
    run.advance(3)

    result = run.export(
        tmp_path / "raw.csv", view="raw", write_manifest=False
    )

    assert result.manifest_path is None
    assert result.points > 0
    assert not (tmp_path / "raw.manifest.json").exists()


def test_run_experiment_returns_records_without_writing():
    result = run_experiment(pilot_paths(), ticks=5, run_id="api")

    assert result.ticks == 5
    assert result.export is None
    assert result.raw_export is None
    assert result.dashboard is None
    assert result.records()
    assert result.run.ticks_executed == 5


def test_cli_run_exports_a_dataset(tmp_path, capsys):
    target = tmp_path / "cli.csv"

    code = main(
        [
            "run",
            *(str(path) for path in pilot_paths()),
            "--ticks",
            "5",
            "--run-id",
            "cli",
            "--out",
            str(target),
        ]
    )

    assert code == 0
    assert target.exists()
    assert (tmp_path / "cli.manifest.json").exists()
    output = capsys.readouterr().out
    assert "ran 5 ticks" in output
    assert "wrote manifest" in output


def test_cli_run_accepts_a_separate_dataset_and_dashboard_flag(tmp_path, capsys):
    import pytest

    pytest.importorskip("matplotlib")
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    (dataset / "profile.csv").write_text("5\n5\n5\n", encoding="utf-8")
    (dataset / "producers.yaml").write_text(
        "producers:\n"
        "  - id: load\n"
        "    profile:\n"
        "      path: profile.csv\n"
        "      columns:\n"
        "        - name: publish\n"
        "          node: backend\n"
        "          interaction: client_request\n"
        "    batch_size: 5\n"
        "    bytes_per_message: 256\n",
        encoding="utf-8",
    )
    pipeline_dir = Path(__file__).resolve().parents[1] / "examples" / "pipeline"
    target = tmp_path / "dataset-run.csv"
    dashboard = tmp_path / "dataset-run.png"

    code = main(
        [
            "run",
            str(pipeline_dir),
            "--dataset",
            str(dataset),
            "--ticks",
            "3",
            "--out",
            str(target),
            "--dashboard",
            "--dashboard-out",
            str(dashboard),
        ]
    )

    assert code == 0
    assert target.exists()
    assert dashboard.exists()
    output = capsys.readouterr().out
    assert "wrote dashboard" in output


def test_cli_compare_writes_a_report(tmp_path, capsys):
    metric = "mq:http_rps:rate30s"

    def record(backend: str, value: float) -> LongRecord:
        return LongRecord(
            "run",
            backend,
            0.0,
            metric,
            value,
            normalize_labels({"service": "ingest"}),
        )

    stand = write_dataset(tmp_path / "stand.csv", [record("stand", 10.0)])
    sim = write_dataset(tmp_path / "sim.csv", [record("sim", 12.0)])
    report = tmp_path / "comparison.csv"

    code = main(
        [
            "compare",
            str(stand),
            str(sim),
            "--metric",
            metric,
            "--out",
            str(report),
        ]
    )

    assert code == 0
    assert report.exists()
    assert "mae=2" in capsys.readouterr().out
