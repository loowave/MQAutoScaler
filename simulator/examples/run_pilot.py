"""Run the pilot pipeline and export its series as a long-format dataset.

The default export is the ``mq:*`` recording-rule view, the same series the
stand's Prometheus export contains, so :mod:`mqsim.compare` can line the two runs
up.  ``--raw`` also writes the materialised raw Prometheus series.

This script is a plotting-friendly wrapper around :class:`mqsim.Run`; the
generic command is ``python -m mqsim run``.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from mqsim import Run
from metric_plots import write_plots

DEFAULT_CONFIG = Path(__file__).parent / "pilot"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "config",
        nargs="*",
        default=None,
        help="YAML files; default: examples/pilot/*.yaml",
    )
    parser.add_argument("--ticks", type=int, default=None)
    parser.add_argument("--drain-seconds", type=float, default=30.0)
    parser.add_argument("--run-id", default="pilot-sim")
    parser.add_argument(
        "--out",
        default="runs/pilot-sim.csv",
        help="long-format output (.csv or .parquet)",
    )
    parser.add_argument(
        "--raw",
        default=None,
        help="also write the raw Prometheus view to this .csv/.parquet",
    )
    args = parser.parse_args(argv)

    paths = args.config or sorted(DEFAULT_CONFIG.glob("*.yaml"))
    run = Run.from_yaml(*paths, run_id=args.run_id)
    ticks = (
        args.ticks
        if args.ticks is not None
        else run.planned_ticks(drain_seconds=args.drain_seconds)
    )
    run.advance(ticks)

    plot_paths = write_plots(run.manager, Path("./runs/plots/pilot"))
    print(f"wrote {len(plot_paths)} plots to runs/plots/pilot")

    result = run.export(args.out, view="mq")
    print(
        f"ran {ticks} ticks; wrote {result.points} mq:* points "
        f"({result.series} series) to {result.dataset}"
    )
    if result.manifest_path is not None:
        print(f"wrote manifest to {result.manifest_path}")

    if args.raw:
        raw = run.export(args.raw, view="raw", write_manifest=False)
        print(f"wrote {raw.points} raw points to {raw.dataset}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
