"""Workload profiles: rows are ticks, columns are request endpoints.

The profile format is fixed and shared with the stand: a plain matrix with no
header and no time column.  Row ``i`` is the workload for simulator tick ``i``;
field ``j`` is the number of requests for the ``j``-th declared endpoint.  The
tick length comes from the experiment manager (one row per simulated tick), not
from the file.  Column names live in the simulator configuration so the file
stays data-only.

Example (one endpoint, 20 requests per tick for two ticks, then 40)::

    20
    20
    40
    40
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


class ProfileError(ValueError):
    """Raised when a workload profile file is invalid."""


@dataclass(frozen=True)
class ProfileColumn:
    """One profile column: its name and the system input it feeds."""

    name: str
    node: str
    interaction: str

    def __post_init__(self) -> None:
        for field in ("name", "node", "interaction"):
            if not getattr(self, field):
                raise ProfileError(f"profile column {field} must be non-empty")


@dataclass(frozen=True)
class TickProfile:
    """A validated per-tick workload matrix."""

    path: str
    columns: tuple[ProfileColumn, ...]
    rows: tuple[tuple[int, ...], ...]

    @property
    def ticks(self) -> int:
        return len(self.rows)

    def counts(self, index: int) -> tuple[int, ...]:
        return self.rows[index]

    def total_requests(self) -> int:
        return sum(sum(row) for row in self.rows)


def load_profile(
    path: str | Path, columns: list[ProfileColumn] | tuple[ProfileColumn, ...]
) -> TickProfile:
    """Read and validate a profile file against the declared columns."""
    columns = tuple(columns)
    if not columns:
        raise ProfileError("a profile needs at least one column")
    names = [column.name for column in columns]
    if len(set(names)) != len(names):
        raise ProfileError(f"duplicate profile column name(s): {names}")

    source = Path(path)
    try:
        text = source.read_text(encoding="utf-8")
    except OSError as exc:
        raise ProfileError(f"cannot read profile {source}: {exc}") from exc

    rows: list[tuple[int, ...]] = []
    for line_number, line in enumerate(text.splitlines(), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        fields = [field.strip() for field in stripped.split(",")]
        if len(fields) != len(columns):
            raise ProfileError(
                f"{source}:{line_number}: expected {len(columns)} column(s) "
                f"{names}, got {len(fields)} field(s)"
            )
        values: list[int] = []
        for position, field in enumerate(fields, start=1):
            try:
                value = int(field, 10)
            except ValueError:
                raise ProfileError(
                    f"{source}:{line_number}: column {position} must be an "
                    f"integer count, got {field!r}"
                ) from None
            if value < 0:
                raise ProfileError(
                    f"{source}:{line_number}: column {position} must be >= 0"
                )
            values.append(value)
        rows.append(tuple(values))

    if not rows:
        raise ProfileError(f"{source}: profile has no data rows")
    return TickProfile(str(source), columns, tuple(rows))
