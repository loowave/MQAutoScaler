#!/usr/bin/env python3
"""Train a causal Kafka backlog-growth baseline on real fit/validation runs."""
import argparse
import json
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

# All features use the same series semantics on every run. Do not mix unrelated pods/topics.
SERIES = {
    "lag": ("mq:kafka_lag", {"topic": "events-raw", "consumergroup": "enricher"}),
    "load_rps": ("mq:load_rps:rate30s", {"name": "publish"}),
    "processed_rps": ("mq:biz_events_processed:rate1m", {"status": "ok"}),
    "e2e_p95": ("mq:biz_end_to_end_seconds:p95", {}),
    "consumer_rho": ("mq:consumer_rho:ratio_rate1m", {"service": "enricher", "topic": "events-raw"}),
    "cpu": ("mq:cpu_utilization:ratio", {"namespace": "platform", "workload": "enricher"}),
    "replicas": ("mq:replicas_available", {"namespace": "platform", "workload": "enricher"}),
}
FEATURES = tuple(SERIES) + ("lag_trend_15s",)


def build_run_rows(rows, horizon_s=60, threshold=20.0, trend_window_s=15, step_s=5):
    """Features at t use only data at/before t; label compares two future windows."""
    if horizon_s < 2 * trend_window_s or any(n % step_s for n in (horizon_s, trend_window_s)):
        raise ValueError("Horizon and trend must be compatible with the sample grid")
    frame = pd.DataFrame(rows)
    required = {"t_offset_s", "metric", "value"}
    if not required.issubset(frame.columns):
        raise ValueError(f"metrics require columns {sorted(required)}")
    frame = frame.dropna(subset=["t_offset_s", "metric"]).copy()
    frame["value"] = pd.to_numeric(frame["value"], errors="coerce").replace([np.inf, -np.inf], np.nan)
    frame["time"] = pd.to_numeric(frame["t_offset_s"], errors="raise")
    times = pd.Index(sorted(frame["time"].unique()), name="time")
    values = pd.DataFrame(index=times)
    for feature, (metric, labels) in SERIES.items():
        subset = frame[frame.metric == metric]
        for name, value in labels.items():
            subset = subset[subset[name] == value] if name in subset else subset.iloc[:0]
        if subset.time.duplicated().any():
            raise ValueError(f"Ambiguous series for {feature}")
        values[feature] = subset.set_index("time").value.reindex(times)
    lag = values["lag"]
    values["lag_trend_15s"] = lag - lag.reindex(times - trend_window_s).to_numpy()
    labels = {}
    for t in times:
        if not np.isfinite(lag.loc[t]):
            continue
        first = lag.reindex(np.arange(t + step_s, t + trend_window_s + step_s, step_s))
        final = lag.reindex(np.arange(t + horizon_s - trend_window_s + step_s,
                                      t + horizon_s + step_s, step_s))
        if first.isna().any() or final.isna().any():
            continue
        labels[t] = int(final.median() - first.median() > threshold)
    result = values.loc[list(labels)].copy()
    result["label"] = pd.Series(labels, dtype=int)
    return result


def read_runs(root, horizon_s=60, threshold=20.0):
    runs = []
    for path in sorted(Path(root).rglob("metrics.parquet")):
        directory = path.parent
        paths = {name: directory / name for name in ("meta.json", "run.yaml", "summary.json")}
        if not all(p.is_file() for p in paths.values()):
            continue
        meta, run, summary = [json.loads(p.read_text()) for p in paths.values()]
        if meta.get("role") not in ("fit", "validation") or run.get("backend") != "stand":
            continue
        if not summary.get("profile_exact") or not summary.get("drained") or run.get("scale_at") is not None:
            continue
        if run.get("initial_replicas") != 2:
            continue
        table = pd.read_parquet(path)
        # Exclude profile warmup, route from the original metadata and avoid future beyond run end.
        samples = build_run_rows(table, horizon_s=horizon_s, threshold=threshold, step_s=run["step_s"])
        samples = samples.loc[samples.index >= meta.get("warmup_s", 30)]
        if samples.empty:
            continue
        samples["run"] = run["run_id"]
        samples["profile"] = meta["name"]
        samples["role"] = meta["role"]
        runs.append(samples)
    return runs


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--horizon", type=int, default=60)
    parser.add_argument("--threshold", type=float, default=20.0)
    args = parser.parse_args(argv)
    runs = read_runs(args.runs, args.horizon, args.threshold)
    if not runs:
        parser.error("no eligible fit/validation runs found")
    data = pd.concat(runs)
    fit, val = data[data.role == "fit"], data[data.role == "validation"]
    if set(fit.profile) & set(val.profile):
        parser.error("same load profile appears on both sides")
    if fit.label.nunique() != 2 or val.label.nunique() != 2:
        parser.error("fit and validation each require positive and negative labels")

    model = make_pipeline(SimpleImputer(strategy="median", add_indicator=True),
                          StandardScaler(), LogisticRegression(max_iter=1000, class_weight="balanced"))
    model.fit(fit[list(FEATURES)], fit.label)
    probabilities = model.predict_proba(val[list(FEATURES)])[:, 1]
    baseline = val["lag_trend_15s"].fillna(0).to_numpy()

    def scores(y, pred):
        return {"pr_auc": float(average_precision_score(y, pred)), "roc_auc": float(roc_auc_score(y, pred))}

    args.out.mkdir(parents=True, exist_ok=True)
    metrics = {
        "horizon_s": args.horizon, "label": "median(lag final 15s) - median(lag first 15s) > threshold",
        "threshold": args.threshold, "features": list(FEATURES),
        "fit": {"runs": sorted(fit.run.unique().tolist()), "profiles": sorted(fit.profile.unique().tolist()),
                "rows": len(fit), "positive": int(fit.label.sum()), "missing": fit[list(FEATURES)].isna().sum().to_dict()},
        "validation": {"runs": sorted(val.run.unique().tolist()), "profiles": sorted(val.profile.unique().tolist()),
                       "rows": len(val), "positive": int(val.label.sum()),
                       "missing": val[list(FEATURES)].isna().sum().to_dict(),
                       "model": scores(val.label, probabilities), "lag_trend_baseline": scores(val.label, baseline)},
    }
    (args.out / "metrics.json").write_text(json.dumps(metrics, indent=2) + "\n")
    (args.out / "feature_schema.json").write_text(json.dumps(
        {"features": FEATURES, "series": SERIES, "label_definition": metrics["label"]}, indent=2) + "\n")
    joblib.dump(model, args.out / "model.joblib")
    predictions = val[["run", "profile", "label"]].copy()
    predictions["score"] = probabilities
    predictions["baseline_lag_trend"] = baseline
    predictions.reset_index(names="t_offset_s").to_parquet(args.out / "predictions.parquet", index=False)


if __name__ == "__main__":
    main()
