"""Long-format datasets: conversion, CSV round-trip and optional Parquet."""

from __future__ import annotations

import pytest

from mqsim import SeriesSample
from mqsim.dataset import (
    DatasetError,
    LongRecord,
    filter_metrics,
    read_dataset,
    samples_to_records,
    write_dataset,
)
from mqsim.observations import normalize_labels


def record(metric: str, value: float, t: float = 0.0, **labels: str) -> LongRecord:
    return LongRecord(
        run_id="run",
        backend="sim",
        t_offset_s=t,
        metric=metric,
        value=value,
        labels=normalize_labels(labels),
    )


def test_samples_become_sorted_records():
    records = samples_to_records(
        [
            SeriesSample(2.0, "b", 2.0, normalize_labels({"service": "ingest"})),
            SeriesSample(1.0, "a", 1.0),
        ],
        run_id="run",
    )

    assert [(item.t_offset_s, item.metric) for item in records] == [(1.0, "a"), (2.0, "b")]
    assert records[1].labels == (("service", "ingest"),)


def test_samples_to_records_validates_backend_and_run_id():
    with pytest.raises(DatasetError, match="backend must be one of"):
        samples_to_records([], run_id="run", backend="other")
    with pytest.raises(DatasetError, match="run_id must be non-empty"):
        samples_to_records([], run_id="")


def test_csv_round_trip(tmp_path):
    records = [
        record("requests_total", 1.5, 0.0, service="ingest", code="202"),
        record("lag", 0.0, 1.0, topic="events-raw"),
    ]
    target = write_dataset(tmp_path / "run.csv", records)

    loaded = read_dataset(target)

    assert loaded == records


def test_csv_header_unions_label_columns(tmp_path):
    target = write_dataset(
        tmp_path / "run.csv",
        [record("a", 1.0, b="2", a="1"), record("b", 2.0)],
    )

    header = target.read_text(encoding="utf-8").splitlines()[0]

    assert header == "run_id,backend,t_offset_s,metric,value,a,b"


def test_read_dataset_filters_by_backend(tmp_path):
    records = [
        record("a", 1.0),
        LongRecord("run", "stand", 0.0, "a", 1.0),
    ]
    target = write_dataset(tmp_path / "run.csv", records)

    assert [item.backend for item in read_dataset(target, backend="stand")] == [
        "stand"
    ]


def test_missing_required_columns_are_reported(tmp_path):
    path = tmp_path / "run.csv"
    path.write_text("run_id,backend,t_offset_s,metric\nrun,sim,0,a\n", encoding="utf-8")

    with pytest.raises(DatasetError, match="missing required column"):
        read_dataset(path)


def test_non_numeric_values_are_reported(tmp_path):
    path = tmp_path / "run.csv"
    path.write_text(
        "run_id,backend,t_offset_s,metric,value\nrun,sim,zero,a,1\n", encoding="utf-8"
    )

    with pytest.raises(DatasetError, match="must be numbers"):
        read_dataset(path)


def test_empty_values_are_treated_as_missing(tmp_path):
    path = tmp_path / "run.csv"
    path.write_text(
        "run_id,backend,t_offset_s,metric,value\n"
        "run,stand,0,a,1\n"
        "run,stand,5,a,\n",
        encoding="utf-8",
    )

    loaded = read_dataset(path)

    assert [(item.t_offset_s, item.value) for item in loaded] == [(0.0, 1.0)]


def test_unsupported_suffixes_are_rejected(tmp_path):
    with pytest.raises(DatasetError, match="unsupported dataset suffix"):
        write_dataset(tmp_path / "run.txt", [record("a", 1.0)])
    path = tmp_path / "run.json"
    path.write_text("[]", encoding="utf-8")
    with pytest.raises(DatasetError, match="unsupported dataset suffix"):
        read_dataset(path)


def test_empty_datasets_cannot_be_written(tmp_path):
    with pytest.raises(DatasetError, match="empty dataset"):
        write_dataset(tmp_path / "run.csv", [])


def test_parquet_round_trip(tmp_path):
    pytest.importorskip("pyarrow")
    records = [
        record("requests_total", 1.5, 0.0, service="ingest"),
        record("lag", 2.5, 1.0, topic="events-raw"),
    ]
    target = write_dataset(tmp_path / "run.parquet", records)

    assert read_dataset(target) == records


def test_parquet_null_samples_are_treated_as_missing(tmp_path):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    target = tmp_path / "run.parquet"
    pq.write_table(pa.table({"run_id": ["run", "run"], "backend": ["stand", "stand"],
                             "t_offset_s": [0, 5], "metric": ["a", "a"],
                             "value": [1.0, None]}), target)
    assert [(item.t_offset_s, item.value) for item in read_dataset(target)] == [(0.0, 1.0)]


def test_filter_metrics_keeps_only_requested_names():
    records = [record("a", 1.0), record("b", 2.0)]

    assert [item.metric for item in filter_metrics(records, ["b"])] == ["b"]
    assert filter_metrics(records, None) == records
