"""Command-line entry point: ``python -m mqsim run|compare|fit``."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .compare import (
    DEFAULT_METRICS,
    IDENTITY_LABELS,
    compare_records,
    plot_comparison,
    write_report_csv,
)
from .dataset import read_dataset, write_dataset
from .fit import Evaluation, fit, pilot_space, run_sim, ticks_for
from .run import (
    DEFAULT_DRAIN_SECONDS,
    VIEWS,
    build_run,
    load_dataset_spec,
    run_experiment,
)

_DEFAULT_CONFIG_DIR = Path(__file__).resolve().parents[1] / "examples" / "pilot"


def _config_paths(
    values: list[str] | None, *, exclude_producers: bool = False
) -> list[Path]:
    if values:
        paths: list[Path] = []
        for value in values:
            source = Path(value)
            if source.is_dir():
                entries = sorted(source.glob("*.yaml"))
                if exclude_producers:
                    entries = [
                        entry for entry in entries if entry.name != "producers.yaml"
                    ]
                if not entries:
                    raise SystemExit(f"no YAML files found in {source}")
                paths.extend(entries)
            else:
                paths.append(source)
        return paths
    paths = sorted(_DEFAULT_CONFIG_DIR.glob("*.yaml"))
    if exclude_producers:
        paths = [path for path in paths if path.name != "producers.yaml"]
    if not paths:
        raise SystemExit(
            f"no YAML files found in {_DEFAULT_CONFIG_DIR}; pass config paths"
        )
    return paths


def _label_text(labels: tuple[tuple[str, str], ...]) -> str:
    return ",".join(f"{key}={value}" for key, value in labels) or "-"


def _run(args: argparse.Namespace) -> int:
    if args.dataset and not args.config:
        raise SystemExit(
            "when --dataset is given, pass the service graph config paths "
            "explicitly (or a directory such as examples/pipeline)"
        )
    paths = _config_paths(args.config, exclude_producers=bool(args.dataset))
    dashboard: bool | str = False
    if args.dashboard:
        dashboard = args.dashboard_out if args.dashboard_out else True
    try:
        result = run_experiment(
            paths,
            dataset=args.dataset,
            run_id=args.run_id,
            ticks=args.ticks,
            drain_seconds=args.drain_seconds,
            view=args.view,
            out=args.out,
            raw_out=args.raw_out,
            write_manifest=not args.no_manifest,
            dashboard=dashboard,
            dashboard_title=args.run_id,
        )
    except (RuntimeError, ValueError) as exc:
        raise SystemExit(str(exc)) from None
    if not args.quiet and result.export is not None:
        print(
            f"ran {result.ticks} ticks; wrote {result.export.points} "
            f"{args.view} points ({result.export.series} series) to "
            f"{result.export.dataset}"
        )
        if result.export.manifest_path is not None:
            print(f"wrote manifest to {result.export.manifest_path}")
    if not args.quiet and result.raw_export is not None:
        print(
            f"wrote {result.raw_export.points} raw points to "
            f"{result.raw_export.dataset}"
        )
    if not args.quiet and result.dashboard is not None:
        print(f"wrote dashboard to {result.dashboard}")
    return 0


def _compare(args: argparse.Namespace) -> int:
    metrics = args.metrics or list(DEFAULT_METRICS)
    label_keys = tuple(args.label_keys or IDENTITY_LABELS)
    stand = read_dataset(args.stand, backend="stand")
    sim = read_dataset(args.sim, backend="sim")
    report = compare_records(
        stand, sim, metrics=metrics, label_keys=label_keys
    )

    for comparison in report.comparisons:
        print(
            f"{comparison.metric} {{{_label_text(comparison.labels)}}}: "
            f"mae={comparison.mae:.4g} bias={comparison.bias:+.4g} "
            f"points={comparison.points}"
        )
    print(
        f"matched {len(report.comparisons)} series; "
        f"stand-only {len(report.unmatched_stand)}, "
        f"sim-only {len(report.unmatched_sim)}"
    )
    target = write_report_csv(report, args.out)
    print(f"wrote {target}")

    if args.plot:
        paths = plot_comparison(
            stand, sim, report, args.plot, label_keys=label_keys
        )
        print(f"wrote {len(paths)} plots to {args.plot}")
    return 0


def _suite(args: argparse.Namespace) -> int:
    from .suite import run_suite

    try:
        result = run_suite(
            args.spec,
            workers=args.workers,
            serial=args.serial,
        )
    except (RuntimeError, ValueError) as exc:
        raise SystemExit(str(exc)) from None
    rows = result["rows"]
    ran = sum(1 for row in rows if row["status"] == "ran")
    skipped = len(rows) - ran
    print(
        f"suite {result['scenario']}: {ran} ran, {skipped} skipped; "
        f"index {result['index']}"
    )
    return 0


def _serialise(evaluation: Evaluation) -> dict:
    return {
        "score": evaluation.score,
        "comparisons": evaluation.comparisons,
        "values": {
            f"{node}.{param}": value
            for (node, param), value in sorted(evaluation.values.items())
        },
    }


def _fit(args: argparse.Namespace) -> int:
    paths = _config_paths(args.config, exclude_producers=bool(args.dataset))
    try:
        config = build_run(paths, dataset=args.dataset).config
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    stand = read_dataset(args.stand, backend="stand")
    metrics = args.metrics or list(DEFAULT_METRICS)
    if args.ticks is not None:
        ticks = args.ticks
    else:
        drain = args.drain_seconds
        if drain is None and args.dataset is not None:
            spec = load_dataset_spec(args.dataset)
            if spec is not None and spec.drain_seconds is not None:
                drain = spec.drain_seconds
        if drain is None:
            drain = DEFAULT_DRAIN_SECONDS
        ticks = ticks_for(config, drain_seconds=drain)

    def report_progress(evaluation: Evaluation) -> None:
        if args.quiet:
            return
        print(f"score={evaluation.score:.4g} series={evaluation.comparisons}")

    result = fit(
        config,
        stand,
        pilot_space(config),
        ticks=ticks,
        metrics=metrics,
        rounds=args.rounds,
        on_evaluation=report_progress,
    )

    target = Path(args.out)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "ticks": ticks,
        "metrics": metrics,
        "best": _serialise(result.best),
        "history": [_serialise(item) for item in result.history],
    }
    target.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    print(f"best score={result.best.score:.4g} after {len(result.history)} runs")
    for name, value in sorted(result.best.values.items()):
        print(f"  {name[0]}.{name[1]} = {value:g}")
    print(f"wrote {target}")

    if args.write_sim:
        sim = run_sim(config, result.best.values, ticks=ticks)
        print(f"wrote {len(sim)} points to {write_dataset(args.write_sim, sim)}")
    if args.report and result.best.report is not None:
        print(f"wrote {write_report_csv(result.best.report, args.report)}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mqsim",
        description="Run, compare and fit the fixed-step service simulator.",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="run a graph config on a dataset")
    run.add_argument(
        "config",
        nargs="*",
        help="service graph YAML files or a directory; default: examples/pilot",
    )
    run.add_argument(
        "--dataset",
        default=None,
        help=(
            "workload dataset directory (meta.json + profile.csv, or legacy "
            "producers.yaml) or YAML file; kept separate from the graph config"
        ),
    )
    run.add_argument("--ticks", type=int, default=None)
    run.add_argument(
        "--drain-seconds",
        type=float,
        default=None,
        help=(
            "drain window after the workload; defaults to the dataset's "
            "suggested_drain_s, else 30 s"
        ),
    )
    run.add_argument("--run-id", default="sim")
    run.add_argument("--view", choices=VIEWS, default="mq")
    run.add_argument("--out", default="runs/sim.csv")
    run.add_argument("--raw-out", default=None, help="also export the raw view")
    run.add_argument(
        "--dashboard", action="store_true", help="draw a dashboard PNG for the run"
    )
    run.add_argument(
        "--dashboard-out",
        default=None,
        help="dashboard PNG path (default: <out stem>.dashboard.png)",
    )
    run.add_argument("--no-manifest", action="store_true")
    run.add_argument("--quiet", action="store_true")
    run.set_defaults(func=_run)

    compare = commands.add_parser("compare", help="compare stand and sim datasets")
    compare.add_argument("stand", help="stand dataset (.csv or .parquet)")
    compare.add_argument("sim", help="simulated dataset (.csv or .parquet)")
    compare.add_argument(
        "--metric",
        action="append",
        dest="metrics",
        default=None,
        help="metric to compare (repeatable); default: the pilot list",
    )
    compare.add_argument("--out", default="runs/comparison.csv")
    compare.add_argument("--plot", default=None, help="directory for overlay plots")
    compare.add_argument(
        "--label-key",
        action="append",
        dest="label_keys",
        default=None,
        help="labels that identify a series (repeatable)",
    )
    compare.set_defaults(func=_compare)

    fit_parser = commands.add_parser("fit", help="fit parameters to a stand dataset")
    fit_parser.add_argument(
        "config", nargs="*", help="YAML files; default: examples/pilot"
    )
    fit_parser.add_argument(
        "--dataset",
        default=None,
        help=(
            "workload dataset directory (meta.json + profile.csv) or workload "
            "YAML; binds columns to graph entrypoints like `run`"
        ),
    )
    fit_parser.add_argument("--stand", required=True, help="stand dataset")
    fit_parser.add_argument(
        "--metric",
        action="append",
        dest="metrics",
        default=None,
        help="metric to fit (repeatable); default: the pilot list",
    )
    fit_parser.add_argument("--ticks", type=int, default=None)
    fit_parser.add_argument(
        "--drain-seconds",
        type=float,
        default=None,
        help=(
            "drain window after the workload; defaults to the dataset's "
            "suggested_drain_s, else 30 s"
        ),
    )
    fit_parser.add_argument("--rounds", type=int, default=2)
    fit_parser.add_argument("--out", default="runs/fit.json")
    fit_parser.add_argument("--write-sim", default=None)
    fit_parser.add_argument("--report", default=None)
    fit_parser.add_argument("--quiet", action="store_true")
    fit_parser.set_defaults(func=_fit)

    suite_parser = commands.add_parser(
        "suite", help="run a suite of profile datasets on one graph"
    )
    suite_parser.add_argument("spec", help="suite YAML spec file")
    suite_parser.add_argument(
        "--workers", type=int, default=None, help="parallel process count"
    )
    suite_parser.add_argument(
        "--serial", action="store_true", help="run jobs in this process"
    )
    suite_parser.set_defaults(func=_suite)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)
