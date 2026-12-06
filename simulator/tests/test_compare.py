"""Comparing a stand run with a simulated run and scoring the fit."""

from __future__ import annotations

import math

import pytest

from mqsim.compare import (
    ComparisonReport,
    SeriesComparison,
    compare_files,
    compare_records,
    index_by_series,
    score,
    to_rows,
    write_report_csv,
)
from mqsim.dataset import LongRecord, write_dataset
from mqsim.observations import normalize_labels

METRIC = "mq:http_rps:rate30s"


def rec(
    metric: str,
    value: float,
    t: float = 0.0,
    backend: str = "sim",
    **labels: str,
) -> LongRecord:
    return LongRecord(
        run_id="run",
        backend=backend,
        t_offset_s=t,
        metric=metric,
        value=value,
        labels=normalize_labels(labels),
    )


def test_matched_series_report_error_metrics():
    stand = [rec(METRIC, 10.0, t, "stand", service="ingest") for t in (0.0, 1.0, 2.0)]
    sim = [
        rec(METRIC, value, t, service="ingest")
        for t, value in zip((0.0, 1.0, 2.0), (12.0, 10.0, 8.0))
    ]

    report = compare_records(stand, sim)

    assert len(report.comparisons) == 1
    comparison = report.comparisons[0]
    assert comparison.points == 3
    assert comparison.mae == pytest.approx(4 / 3)
    assert comparison.rmse == pytest.approx(math.sqrt(8 / 3))
    assert comparison.bias == pytest.approx(0.0)
    assert comparison.max_abs == pytest.approx(2.0)
    assert comparison.stand_mean == pytest.approx(10.0)
    assert comparison.sim_mean == pytest.approx(10.0)


def test_scrape_labels_are_ignored_when_matching():
    stand = [rec(METRIC, 1.0, namespace="stand", service="ingest")]
    sim = [rec(METRIC, 1.0, namespace="sim", service="ingest")]

    report = compare_records(stand, sim)

    assert report.comparisons[0].mae == 0.0
    assert not report.unmatched_sim
    assert not report.unmatched_stand


def test_aliases_rename_stand_labels():
    stand = [rec(METRIC, 1.0, job="ingest")]
    sim = [rec(METRIC, 1.0, service="ingest")]

    report = compare_records(stand, sim, aliases={"job": "service"})

    assert len(report.comparisons) == 1
    assert report.comparisons[0].labels == (("service", "ingest"),)


def test_one_sided_series_are_reported_as_unmatched():
    stand = [rec(METRIC, 1.0, service="ingest")]
    sim = [rec(METRIC, 1.0, service="kafka")]

    report = compare_records(stand, sim)

    assert not report.comparisons
    assert report.unmatched_stand == ((METRIC, (("service", "ingest"),)),)
    assert report.unmatched_sim == ((METRIC, (("service", "kafka"),)),)


def test_metric_filter_excludes_other_series():
    records = [rec(METRIC, 1.0), rec("mq:kafka_lag", 5.0)]

    index = index_by_series(records)
    assert {key[0] for key in index} == {METRIC, "mq:kafka_lag"}

    report = compare_records(records, records, metrics=[METRIC])
    assert {item.metric for item in report.comparisons} == {METRIC}


def test_score_is_mae_normalised_by_the_stand_mean():
    report = ComparisonReport(
        comparisons=(
            SeriesComparison(
                metric=METRIC,
                labels=(("service", "ingest"),),
                points=3,
                mae=4 / 3,
                rmse=0.0,
                bias=0.0,
                max_abs=2.0,
                stand_mean=10.0,
                sim_mean=10.0,
            ),
        )
    )

    assert score(report) == pytest.approx(4 / 3 / 10)


def test_score_handles_empty_and_zero_weight_reports():
    assert score(ComparisonReport(comparisons=())) == math.inf

    report = ComparisonReport(
        comparisons=(
            SeriesComparison(
                metric=METRIC,
                labels=(),
                points=1,
                mae=1.0,
                rmse=1.0,
                bias=1.0,
                max_abs=1.0,
                stand_mean=1.0,
                sim_mean=2.0,
            ),
        )
    )
    assert score(report, weights={METRIC: 0.0}) == math.inf


def test_report_rows_and_csv(tmp_path):
    report = ComparisonReport(
        comparisons=(
            SeriesComparison(
                metric=METRIC,
                labels=(("service", "ingest"),),
                points=2,
                mae=0.5,
                rmse=0.5,
                bias=-0.5,
                max_abs=0.5,
                stand_mean=2.0,
                sim_mean=1.5,
            ),
        )
    )

    rows = to_rows(report)
    assert rows[0]["labels"] == "service=ingest"

    target = write_report_csv(report, tmp_path / "report.csv")
    lines = target.read_text(encoding="utf-8").splitlines()
    assert lines[0].startswith("metric,labels,points,mae")
    assert len(lines) == 2


def test_compare_files_reads_both_backends(tmp_path):
    stand = [rec(METRIC, 10.0, backend="stand", service="ingest")]
    sim = [rec(METRIC, 10.0, service="ingest")]
    stand_path = write_dataset(tmp_path / "stand.csv", stand)
    sim_path = write_dataset(tmp_path / "sim.csv", sim)

    report = compare_files(stand_path, sim_path)

    assert report.comparisons[0].mae == 0.0
