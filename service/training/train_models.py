"""Обучает модели сервиса на Exathlon и сохраняет их в models/.

    python -m training.train_models --slim <папка с облегчёнными прогонами> --gt <ground_truth.csv>

Облегчённые прогоны готовит 01_eda/exathlon_new.ipynb (Parquet; локальные .pkl тоже подходят).
Результат: models/overload.joblib, models/cause.joblib и models/registry.json
с метриками вне выборки (деление целыми прогонами, как в ноутбуке с моделями).
"""

import argparse
import glob
import json
import os
from datetime import UTC, datetime
from typing import Any

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, average_precision_score, f1_score, roc_auc_score
from sklearn.model_selection import KFold, cross_val_predict
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler

from app.ml.features import CAUSE_FEATURES, CAUSES, OVERLOAD_FEATURES, symlog
from training.features import (
    DECISION_STEP,
    HORIZON,
    build_cause_dataset,
    build_overload_dataset,
    features,
    labels_for,
)

SEED = 42
OVERLOAD_C = 3e-5  # подобрано GridSearchCV в exathlon_first_models.ipynb
RULE_THRESHOLD = 0.9  # правило из разведочного анализа: ρ > 0,9 две минуты подряд


def load_traces(slim_dir: str, gt: pd.DataFrame) -> dict[str, pd.DataFrame]:
    traces = {}
    for path in sorted(glob.glob(f"{slim_dir}/*.parquet") + glob.glob(f"{slim_dir}/*.pkl")):
        name = os.path.basename(path).rsplit(".", 1)[0]
        raw = pd.read_parquet(path) if path.endswith(".parquet") else pd.read_pickle(path)
        f = features(raw)
        f["label"] = labels_for(f, gt[gt.trace_name == name]).values
        traces[name] = f
    return traces


def group_splits(groups: pd.Series, n_splits: int, y: np.ndarray | None = None) -> list[tuple[np.ndarray, np.ndarray]]:
    """KFold по списку прогонов: точки одного прогона не попадают сразу в обучение и в проверку."""
    names = np.array(sorted(groups.unique()))
    g = groups.to_numpy()
    for seed in range(SEED, SEED + 50):
        kf = KFold(n_splits=n_splits, shuffle=True, random_state=seed)
        splits = [(np.where(np.isin(g, names[tr]))[0], np.where(np.isin(g, names[te]))[0]) for tr, te in kf.split(names)]
        if y is None or all(np.unique(y[tr]).size > 1 for tr, _ in splits):
            return splits
    raise ValueError("не удалось разбить так, чтобы в каждом обучении были оба класса")


def false_alarms_per_hour(alarm: np.ndarray, d: pd.DataFrame) -> float:
    """Подряд идущие тревоги считаются одной; ложная, если перегрузки впереди нет."""
    cont = ((d.trace == d.trace.shift()) & (d.sec - d.sec.shift() == DECISION_STEP)).to_numpy()
    edge = alarm & ~(np.roll(alarm, 1) & cont)
    y = d.y.to_numpy()
    hours = (y == 0).sum() * DECISION_STEP / 3600
    return float((edge & (y == 0)).sum() / hours)


def threshold_for(score: np.ndarray, d: pd.DataFrame, max_fa: float) -> float:
    lo, hi = float(score.min()), float(score.max()) + 1e-9
    for _ in range(50):
        mid = (lo + hi) / 2
        if false_alarms_per_hour(score >= mid, d) > max_fa:
            lo = mid
        else:
            hi = mid
    return hi


def overload_model() -> Pipeline:
    return Pipeline(
        [
            ("symlog", FunctionTransformer(symlog)),
            ("impute", SimpleImputer(strategy="median")),
            ("scale", StandardScaler()),
            ("model", LogisticRegression(C=OVERLOAD_C, class_weight="balanced", max_iter=5000)),
        ]
    )


def cause_model() -> Pipeline:
    return Pipeline(
        [
            ("impute", SimpleImputer(strategy="median")),
            ("scale", StandardScaler()),
            ("model", LogisticRegression(C=1.0, class_weight="balanced", max_iter=5000)),
        ]
    )


def metric(name: str, value: float, description: str) -> dict[str, Any]:
    return {"name": name, "value": round(float(value), 4), "description": description}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--slim", required=True)
    p.add_argument("--gt", required=True)
    p.add_argument("--out", default="models")
    args = p.parse_args()

    gt = pd.read_csv(args.gt)
    traces = load_traces(args.slim, gt)
    print(f"прогонов: {len(traces)}")
    trained_at = datetime.now(UTC).isoformat(timespec="seconds")
    os.makedirs(args.out, exist_ok=True)

    # --- задача 1: прогноз перегрузки
    d = build_overload_dataset(traces)
    X, y = d[list(OVERLOAD_FEATURES)].to_numpy(dtype=float), d.y.to_numpy()
    oof = cross_val_predict(overload_model(), X, y, cv=group_splits(d.trace, 5, y), method="predict_proba")[:, 1]
    rule = d["rho_rule_2min"].fillna(0).to_numpy()
    rule_fa = false_alarms_per_hour(rule >= RULE_THRESHOLD, d)
    thr = threshold_for(oof, d, rule_fa)
    alarm = oof >= thr
    print(f"перегрузка: точек {len(d)}, y=1 {y.sum()}, PR-AUC {average_precision_score(y, oof):.3f}")
    overload = overload_model().fit(X, y)
    joblib.dump(overload, f"{args.out}/overload.joblib")

    # --- задача 2: причина сбоя
    t = build_cause_dataset(traces, gt)
    Xc, yc = t[list(CAUSE_FEATURES)].to_numpy(dtype=float), t.cause.to_numpy()
    pred = cross_val_predict(cause_model(), Xc, yc, cv=group_splits(t.trace, 5))
    print(f"причина: событий {len(t)}, доля верных {accuracy_score(yc, pred):.3f}")
    cause = cause_model().fit(Xc, yc)
    assert set(cause.classes_) <= set(CAUSES)
    joblib.dump(cause, f"{args.out}/cause.joblib")

    registry = {
        "trained_at": trained_at,
        "training_data": "Exathlon: 93 прогона Spark Streaming, ~650 часов, 109 размеченных сбоев",
        "sklearn_version": sklearn.__version__,
        "models": [
            {
                "name": "overload",
                "version": "1.0.0",
                "task": f"Начнётся ли перегрузка (очередь ≥ 10 пачек не меньше минуты) в ближайшие {HORIZON // 60} минут",
                "algorithm": f"Логистическая регрессия, C = {OVERLOAD_C}, веса классов, признаки в шкале sign·log(1+|x|)",
                "file": "overload.joblib",
                "features": list(OVERLOAD_FEATURES),
                "classes": ["no_overload", "overload"],
                "threshold": round(thr, 6),
                "trained_at": trained_at,
                "metrics": [
                    metric("pr_auc", average_precision_score(y, oof), "PR-AUC вне выборки, деление по прогонам"),
                    metric("roc_auc", roc_auc_score(y, oof), "ROC-AUC вне выборки, деление по прогонам"),
                    metric("rule_pr_auc", average_precision_score(y, rule), "PR-AUC правила ρ > 0,9 для сравнения"),
                    metric("recall_at_threshold", alarm[y == 1].mean(), "доля точек перед перегрузкой с тревогой"),
                    metric("false_alarms_per_hour", false_alarms_per_hour(alarm, d), "ложных тревог в час при пороге"),
                    metric("positive_share", y.mean(), "доля точек с перегрузкой впереди"),
                ],
            },
            {
                "name": "cause",
                "version": "1.0.0",
                "task": "Причина сбоя по изменению метрик за 3 минуты после начала относительно 10 минут до него",
                "algorithm": "Многоклассовая логистическая регрессия (softmax), веса классов",
                "file": "cause.joblib",
                "features": list(CAUSE_FEATURES),
                "classes": [str(c) for c in cause.classes_],
                "threshold": None,
                "trained_at": trained_at,
                "metrics": [
                    metric("accuracy", accuracy_score(yc, pred), "доля верных вне выборки, деление по прогонам"),
                    metric("macro_f1", f1_score(yc, pred, average="macro"), "macro-F1 вне выборки"),
                    metric("events", len(t), "размеченных событий в обучении"),
                ],
            },
        ],
    }
    with open(f"{args.out}/registry.json", "w", encoding="utf-8") as fh:
        json.dump(registry, fh, ensure_ascii=False, indent=2)

    # примеры для документации: реальная точка перед перегрузкой и реальное событие
    pos = d[(d.y == 1)].iloc[[int(np.argmax(overload.predict_proba(X[d.y.to_numpy() == 1])[:, 1]))]]
    ex = {
        "overload": {k: (None if pd.isna(v) else round(float(v), 4)) for k, v in pos[list(OVERLOAD_FEATURES)].iloc[0].items()},
        "overload_trace": f"{pos.trace.iloc[0]} @ {int(pos.sec.iloc[0])} с",
        "cause": {
            k: (None if pd.isna(v) else round(float(v), 4))
            for k, v in t[t.cause == "cpu_contention"].iloc[0][list(CAUSE_FEATURES)].items()
        },
    }
    with open(f"{args.out}/examples.json", "w", encoding="utf-8") as fh:
        json.dump(ex, fh, ensure_ascii=False, indent=2)
    print("сохранено в", args.out)


if __name__ == "__main__":
    main()
