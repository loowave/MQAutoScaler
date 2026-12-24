"""Long-format datasets shared by the stand export and the simulator.

One row is one point of one series::

    run_id, backend, t_offset_s, metric, value, <label columns...>

``backend`` is ``stand`` or ``sim``; ``t_offset_s`` is seconds from the start of
the load profile, so runs of the same profile line up on a common time axis.
Every other column is a series label (``service``, ``topic``, ``name``, ...).
CSV is always available; Parquet is read and written when ``pyarrow`` is
installed.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

from .observations import SeriesSample, normalize_labels

REQUIRED_COLUMNS = ("run_id", "backend", "t_offset_s", "metric", "value")
BACKENDS = ("stand", "sim")


class DatasetError(ValueError):
    """Raised when a long-format dataset cannot be read or written."""


@dataclass(frozen=True)
class LongRecord:
    """One point of one labelled series."""

    run_id: str
    backend: str
    t_offset_s: float
    metric: str
    value: float
    labels: tuple[tuple[str, str], ...] = ()

    def label_dict(self) -> dict[str, str]:
        return dict(self.labels)


def label_columns(records: Iterable[LongRecord]) -> tuple[str, ...]:
    """Sorted union of label names present in ``records``."""
    names: set[str] = set()
    for record in records:
        names.update(name for name, _ in record.labels)
    return tuple(sorted(names))


def samples_to_records(
    samples: Iterable[SeriesSample],
    *,
    run_id: str,
    backend: str = "sim",
) -> list[LongRecord]:
    """Convert simulator series samples to long-format records."""
    if backend not in BACKENDS:
        raise DatasetError(f"backend must be one of {BACKENDS}, got {backend!r}")
    if not run_id:
        raise DatasetError("run_id must be non-empty")
    records = [
        LongRecord(
            run_id=run_id,
            backend=backend,
            t_offset_s=float(sample.timestamp),
            metric=sample.name,
            value=float(sample.value),
            labels=sample.labels,
        )
        for sample in samples
    ]
    records.sort(key=lambda record: (record.t_offset_s, record.metric, record.labels))
    return records


def write_dataset(path: str | Path, records: Sequence[LongRecord]) -> Path:
    """Write long-format records to ``.csv`` or ``.parquet`` by suffix."""
    target = Path(path)
    if not records:
        raise DatasetError("cannot write an empty dataset")
    target.parent.mkdir(parents=True, exist_ok=True)
    suffix = target.suffix.lower()
    if suffix == ".csv":
        _write_csv(target, records)
    elif suffix in (".parquet", ".pq"):
        _write_parquet(target, records)
    else:
        raise DatasetError(f"unsupported dataset suffix {suffix!r}")
    return target


def read_dataset(path: str | Path, *, backend: str | None = None) -> list[LongRecord]:
    """Read a long-format dataset; ``backend`` filters mixed files."""
    source = Path(path)
    suffix = source.suffix.lower()
    if suffix == ".csv":
        records = _read_csv(source)
    elif suffix in (".parquet", ".pq"):
        records = _read_parquet(source)
    else:
        raise DatasetError(f"unsupported dataset suffix {suffix!r}")
    if backend is not None:
        records = [record for record in records if record.backend == backend]
    records.sort(key=lambda record: (record.t_offset_s, record.metric, record.labels))
    return records


def series_map(
    records: Iterable[LongRecord],
) -> dict[tuple[str, tuple[tuple[str, str], ...]], list[tuple[float, float]]]:
    """Group records into ``(metric, labels) -> [(t_offset_s, value), ...]``."""
    grouped: dict[tuple[str, tuple[tuple[str, str], ...]], list[tuple[float, float]]] = {}
    for record in records:
        grouped.setdefault((record.metric, record.labels), []).append(
            (record.t_offset_s, record.value)
        )
    for points in grouped.values():
        points.sort()
    return grouped


# ---------------------------------------------------------------------------
# CSV
# ---------------------------------------------------------------------------


def _write_csv(target: Path, records: Sequence[LongRecord]) -> None:
    columns = label_columns(records)
    with target.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow([*REQUIRED_COLUMNS, *columns])
        for record in records:
            labels = record.label_dict()
            writer.writerow(
                [
                    record.run_id,
                    record.backend,
                    _format_number(record.t_offset_s),
                    record.metric,
                    _format_number(record.value),
                    *(labels.get(name, "") for name in columns),
                ]
            )


def _read_csv(source: Path) -> list[LongRecord]:
    try:
        handle = source.open("r", newline="", encoding="utf-8")
    except OSError as exc:
        raise DatasetError(f"cannot read {source}: {exc}") from exc
    with handle:
        reader = csv.DictReader(handle)
        missing = [column for column in REQUIRED_COLUMNS if column not in (reader.fieldnames or [])]
        if missing:
            raise DatasetError(
                f"{source}: missing required column(s): {', '.join(missing)}"
            )
        label_names = [
            name for name in (reader.fieldnames or []) if name not in REQUIRED_COLUMNS
        ]
        records: list[LongRecord] = []
        for line_number, row in enumerate(reader, start=2):
            raw_value = row.get("value")
            raw_t_offset = row.get("t_offset_s")
            if raw_value in (None, "") or raw_t_offset in (None, ""):
                # Prometheus exports can contain gaps; treat empty as missing.
                continue
            try:
                t_offset = float(raw_t_offset)
                value = float(raw_value)
            except (TypeError, ValueError):
                raise DatasetError(
                    f"{source}:{line_number}: t_offset_s and value must be numbers"
                ) from None
            labels = tuple(
                (name, row[name])
                for name in label_names
                if row.get(name) not in (None, "")
            )
            records.append(
                LongRecord(
                    run_id=row["run_id"],
                    backend=row["backend"],
                    t_offset_s=t_offset,
                    metric=row["metric"],
                    value=value,
                    labels=normalize_labels(dict(labels)),
                )
            )
    return records


# ---------------------------------------------------------------------------
# Parquet
# ---------------------------------------------------------------------------


def _write_parquet(target: Path, records: Sequence[LongRecord]) -> None:
    pyarrow = _import_pyarrow()
    columns = label_columns(records)
    rows = []
    for record in records:
        labels = record.label_dict()
        row = {
            "run_id": record.run_id,
            "backend": record.backend,
            "t_offset_s": record.t_offset_s,
            "metric": record.metric,
            "value": record.value,
        }
        row.update({name: labels.get(name, "") for name in columns})
        rows.append(row)
    table = pyarrow.Table.from_pylist(rows)
    pyarrow.parquet.write_table(table, target)


def _read_parquet(source: Path) -> list[LongRecord]:
    pyarrow = _import_pyarrow()
    try:
        table = pyarrow.parquet.read_table(source)
    except Exception as exc:  # pyarrow raises several backend-specific errors
        raise DatasetError(f"cannot read {source}: {exc}") from exc
    columns = set(table.column_names)
    missing = [column for column in REQUIRED_COLUMNS if column not in columns]
    if missing:
        raise DatasetError(
            f"{source}: missing required column(s): {', '.join(missing)}"
        )
    label_names = sorted(columns - set(REQUIRED_COLUMNS))
    records: list[LongRecord] = []
    for row in table.to_pylist():
        if row.get("value") is None or row.get("t_offset_s") is None:
            continue
        labels = tuple(
            (name, str(row[name]))
            for name in label_names
            if row.get(name) not in (None, "")
        )
        records.append(
            LongRecord(
                run_id=str(row["run_id"]),
                backend=str(row["backend"]),
                t_offset_s=float(row["t_offset_s"]),
                metric=str(row["metric"]),
                value=float(row["value"]),
                labels=normalize_labels(dict(labels)),
            )
        )
    return records


def _import_pyarrow():
    try:
        import pyarrow  # noqa: PLC0415  (optional dependency)
        import pyarrow.parquet  # noqa: F401,PLC0415
    except ImportError as exc:
        raise DatasetError(
            "Parquet support needs pyarrow; install the optional 'tools' "
            "dependency group or export CSV instead"
        ) from exc
    return pyarrow


def _format_number(value: float) -> str:
    return format(float(value), ".12g")


def filter_metrics(
    records: Iterable[LongRecord], metrics: Iterable[str] | None
) -> list[LongRecord]:
    """Keep only the requested metric names (all when ``metrics`` is None)."""
    if metrics is None:
        return list(records)
    wanted = set(metrics)
    return [record for record in records if record.metric in wanted]
