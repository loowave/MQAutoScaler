"""Convert a simulator profile dataset to the stand replay.js CSV format.

The simulator profile is headerless integer counts (rows = ticks, columns =
endpoints).  The stand's k6 replay expects ``t_offset_s,rps``.  For a single
endpoint dataset this tool converts each row to its per-second rate and writes
a CSV with the same time grid, so one source profile feeds both sides.

Example::

    python datasets/tools/profile_to_replay.py \\
        datasets/profiles/ramp-capacity/profile.csv \\
        --out datasets/profiles/ramp-capacity/replay.csv
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path


def convert(profile: Path, target: Path, *, tick_s: float = 1.0) -> int:
    counts = [
        int(line.strip())
        for line in profile.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["t_offset_s", "rps"])
        for index, count in enumerate(counts):
            writer.writerow([f"{index * tick_s:g}", f"{count / tick_s:g}"])
    return len(counts)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", help="headerless profile.csv path")
    parser.add_argument("--out", required=True, help="output replay CSV")
    parser.add_argument("--tick-s", type=float, default=1.0)
    args = parser.parse_args(argv)
    rows = convert(Path(args.profile), Path(args.out), tick_s=args.tick_s)
    print(f"wrote {rows} rows to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
