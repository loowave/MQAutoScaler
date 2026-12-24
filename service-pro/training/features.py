"""Подготовка обучающих данных из облегчённых прогонов Exathlon.

Функции features, executor_activity и labels_for взяты из 01_eda/exathlon_new.ipynb:
логика та же, добавлены только аннотации типов для mypy. Остальные функции из ноутбука exathlon_first_models.ipynb.
Так признаки при обучении совпадают с разведочным анализом и ноутбуком с моделями.
"""

import numpy as np
import pandas as pd

from app.ml.features import CAUSE_SIGNALS, CAUSES, OVERLOAD_FEATURES

EXEC, NODES = range(1, 6), range(5, 9)

# Параметры задачи 1 те же, что в ноутбуке
DECISION_STEP = 30  # секунд между точками решения
WARMUP = 600  # первые 10 минут прогона пропускаем
QUEUE_LIMIT = 10  # перегрузка: очередь ≥ 10 пачек...
SUSTAIN = 60  # ...не меньше 60 секунд подряд
HORIZON = 300  # предсказываем на 5 минут вперёд
FRESH = 300  # эпизод новый, если 5 минут до него перегрузки не было

# Параметры задачи 2
PRE, POST = 600, 180  # 10 минут до события и 3 минуты после


# ---------------------------------------------------------------- из 01_eda
def features(d: pd.DataFrame) -> pd.DataFrame:
    """Посекундные признаки одного прогона из «облегчённой» таблицы. -1 = нет данных."""
    d = d.replace(-1, np.nan)
    f = pd.DataFrame({"t": d["t"]})
    f["sec"] = d["t"] - d["t"].iloc[0]
    rec, done = d["drv_totalReceivedRecords"], d["drv_totalProcessedRecords"]
    f["in_rate"] = rec.diff().clip(lower=0).rolling(10, min_periods=1).mean()
    f["out_rate"] = done.diff().clip(lower=0).rolling(10, min_periods=1).mean()
    f["lag_records"] = rec - done
    f["queue"] = d["drv_waitingBatches"]
    f["sched_delay_s"] = d["drv_lastCompletedBatch_schedulingDelay"] / 1000
    f["proc_delay_s"] = d["drv_lastCompletedBatch_processingDelay"] / 1000
    sub = d["drv_lastReceivedBatch_submissionTime"].dropna().diff()
    f["interval_s"] = round(float(sub[(sub > 0) & (sub < 120000)].median()) / 1000)
    f["rho"] = f["proc_delay_s"] / f["interval_s"]
    act = executor_activity(d)
    f["n_exec"] = act.sum(axis=1)
    for i in EXEC:
        f[f"slot{i}"] = act[i].astype(int)
    cpu = pd.concat([d[f"{i}_executor_cpuTime_count"].diff() for i in EXEC], axis=1) / 1e9
    run = pd.concat([d[f"{i}_executor_runTime_count"].diff() for i in EXEC], axis=1) / 1e3
    gc = pd.concat([d[f"{i}_executor_jvmGCTime_count"].diff() for i in EXEC], axis=1) / 1e3
    f["exec_cpu_cores"] = cpu.clip(lower=0).sum(axis=1, min_count=1).rolling(10, min_periods=1).mean()
    f["exec_run_s"] = run.clip(lower=0).sum(axis=1, min_count=1).rolling(10, min_periods=1).mean()
    f["cpu_share"] = (f["exec_cpu_cores"] / f["exec_run_s"]).where(f["exec_run_s"] > 0.05)
    f["exec_gc_s"] = gc.clip(lower=0).sum(axis=1, min_count=1).rolling(10, min_periods=1).mean()
    f["exec_heap_gb"] = pd.concat([d[f"{i}_jvm_heap_used_value"] for i in EXEC], axis=1).sum(axis=1, min_count=1) / 1024
    f["drv_heap_gb"] = d["drv_jvm_heap_used_value"] / 1024
    busy = pd.concat([100 - d[f"node{n}_CPU_ALL_Idle%"] / 10 for n in NODES], axis=1)
    for k, n in enumerate(NODES):
        f[f"node{n}_cpu"] = busy.iloc[:, k]
    f["node_cpu_max"] = busy.max(axis=1)
    f["node_cpu_mean"] = busy.mean(axis=1)
    f["node_mem_used_gb"] = sum(d[f"node{n}_MEM_memtotal"] - d[f"node{n}_MEM_memfree"] for n in NODES) / 1024
    return f


def executor_activity(d: pd.DataFrame, max_gap: int = 60) -> pd.DataFrame:
    """Какие слоты исполнителей активны каждую секунду. Короткие пропуски телеметрии (≤ 60 с) заполняем."""
    act = pd.DataFrame({i: d[f"{i}_executor_runTime_count"].replace(-1, np.nan).notna() for i in EXEC})
    for i in EXEC:
        a = act[i].values.astype(int)
        ch = np.flatnonzero(np.diff(np.r_[-1, a, -1]) != 0)
        for s, e in zip(ch[:-1], ch[1:], strict=True):
            if a[s] == 0 and s > 0 and e < len(a) and (e - s) <= max_gap:
                act.iloc[s:e, i - 1] = True
    return act


def labels_for(f: pd.DataFrame, gt_rows: pd.DataFrame) -> pd.Series:
    """Метка каждой секунды: тип аномалии или 'normal'."""
    lab = pd.Series("normal", index=f.index)
    for r in gt_rows.to_dict("records"):
        start = float(r["root_cause_start"])
        end = float(r["extended_effect_end"]) if pd.notna(r["extended_effect_end"]) else float(r["root_cause_end"])
        lab[(f["t"] >= start) & (f["t"] <= max(end, start + 60))] = str(r["anomaly_type"])
    return lab


# ---------------------------------------------------------------- из ноутбука с моделями, задача 1
def roll(s: pd.Series, w: int, fn: str = "mean") -> pd.Series:
    result: pd.Series = getattr(s.rolling(w, min_periods=max(1, w // 3)), fn)()
    return result


def window_features(f: pd.DataFrame) -> pd.DataFrame:
    """Признаки в каждую секунду только по прошлому: все окна заканчиваются в момент t."""
    x = pd.DataFrame(index=f.index)
    tau = float(f["interval_s"].iloc[0])
    rho = f["rho"]
    for w in (60, 120, 300, 600):
        x[f"rho_mean_{w}"] = roll(rho, w)
    m1 = rho.rolling(60, min_periods=20).median()
    x["rho_rule_2min"] = pd.concat([m1, m1.shift(60)], axis=1).min(axis=1, skipna=False)
    x["rho_max_120"] = roll(rho, 120, "max")
    x["rho_trend"] = x["rho_mean_120"] - x["rho_mean_600"]
    x["stall_120"] = (x["rho_max_120"] > 3).astype(float)
    q = f["queue"]
    x["queue_now"] = q
    x["queue_max_120"] = roll(q, 120, "max")
    x["queue_slope_300"] = (q - q.shift(300)) / 5
    x["wait_rel_120"] = roll(f["sched_delay_s"], 120) / tau
    base_in = f["in_rate"].rolling(1800, min_periods=300).median().shift(60)
    x["in_ratio_60"] = roll(f["in_rate"], 60) / (base_in + 1)
    x["in_ratio_300"] = roll(f["in_rate"], 300) / (base_in + 1)
    x["in_trend"] = x["in_ratio_60"] - x["in_ratio_300"]
    x["out_in_ratio_120"] = roll(f["out_rate"], 120) / (roll(f["in_rate"], 120) + 1)
    lag_b = f["lag_records"] / (base_in * tau + 1)
    x["lag_batches"] = lag_b
    x["lag_growth_120"] = (lag_b - lag_b.shift(120)) / 2
    x["cpu_share_120"] = roll(f["cpu_share"], 120)
    x["cpu_share_delta"] = x["cpu_share_120"] - roll(f["cpu_share"], 600).shift(120)
    x["exec_cpu_ratio"] = roll(f["exec_cpu_cores"], 120) / (roll(f["exec_cpu_cores"], 1800).shift(120) + 0.05)
    x["node_cpu_max_120"] = roll(f["node_cpu_max"], 120)
    x["node_cpu_delta"] = x["node_cpu_max_120"] - roll(f["node_cpu_max"], 600).shift(120)
    x["heap_delta_300"] = f["exec_heap_gb"] - f["exec_heap_gb"].shift(300)
    x["gc_ratio"] = roll(f["exec_gc_s"], 120) / (roll(f["exec_gc_s"], 1800).shift(120) + 0.01)
    x["n_exec"] = f["n_exec"]
    x["n_exec_drop"] = roll(f["n_exec"], 600, "max") - f["n_exec"]
    x["interval_s"] = tau
    x = x.replace([np.inf, -np.inf], np.nan)
    assert tuple(x.columns) == OVERLOAD_FEATURES, "порядок признаков разошёлся с app.ml.features"
    return x


def make_target(f: pd.DataFrame, horizon: int = HORIZON) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Будущая перегрузка, допустимость точки и начала эпизодов по посекундной очереди."""
    q = f["queue"].fillna(0).to_numpy()
    n = len(q)
    hi = pd.Series((q >= QUEUE_LIMIT).astype(float))
    over = hi[::-1].rolling(SUSTAIN, min_periods=SUSTAIN).min()[::-1].fillna(0)
    future = over[::-1].rolling(horizon, min_periods=1).max()[::-1].shift(-1).fillna(0).to_numpy()
    valid = np.arange(n) <= n - 1 - horizon - SUSTAIN
    calm = pd.Series(q).rolling(60, min_periods=1).max().to_numpy() < QUEUE_LIMIT
    before = over.shift(1).rolling(FRESH, min_periods=1).max().fillna(0).to_numpy()
    onset = (over.to_numpy() == 1) & (before == 0)
    return future, valid, calm, onset


def build_overload_dataset(traces: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Точки решения всех прогонов: признаки, цель y, прогон, приложение, секунда."""
    parts = []
    for name, f in traces.items():
        x = window_features(f)
        future, valid, calm, _ = make_target(f)
        sec = f["sec"].to_numpy().astype(int)
        keep = (sec >= WARMUP) & (sec % DECISION_STEP == 0) & valid & calm
        d = x.loc[keep].copy()
        d["y"] = (future[keep] > 0).astype(int)
        d["sec"] = sec[keep]
        d["trace"] = name
        d["app"] = int(name.split("_")[0])
        parts.append(d)
    data: pd.DataFrame = pd.concat(parts, ignore_index=True).sort_values(["trace", "sec"]).reset_index(drop=True)
    return data


# ---------------------------------------------------------------- из ноутбука с моделями, задача 2
def event_features(f: pd.DataFrame, t0: float, post: int = POST) -> dict[str, float]:
    rel = f["t"] - t0
    pre, aft = f[(rel >= -PRE) & (rel < 0)], f[(rel >= 0) & (rel < post)]
    out: dict[str, float] = {}
    for c in CAUSE_SIGNALS:
        a, b = pre[c].median(), aft[c].median()
        ok = pd.notna(a) and pd.notna(b)
        out[f"log2_{c}"] = float(np.clip(np.log2((b + 1e-3) / (a + 1e-3)), -6, 6)) if ok else np.nan
    out["rho_after"] = aft["rho"].median()
    out["rho_after_max"] = aft["rho"].max()
    out["queue_after_max"] = aft["queue"].max()
    out["n_exec_drop"] = pre["n_exec"].median() - aft["n_exec"].min() if len(pre) and len(aft) else np.nan
    out["n_exec_min_after"] = aft["n_exec"].min() if len(aft) else np.nan
    out["missing_after"] = aft["rho"].isna().mean() if len(aft) else np.nan
    base = pre["in_rate"].median()
    ok = bool(len(aft)) and bool(pd.notna(base)) and bool(base > 0)
    out["no_input_share"] = (aft["in_rate"] < 0.05 * base).mean() if ok else np.nan
    out["node_cpu_after"] = aft["node_cpu_max"].median()
    return out


def build_cause_dataset(traces: dict[str, pd.DataFrame], gt: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for r in gt[gt.anomaly_type.isin(CAUSES)].to_dict("records"):
        name = str(r["trace_name"])
        if name in traces:
            rows.append(
                {**event_features(traces[name], float(r["root_cause_start"])), "trace": name, "cause": str(r["anomaly_type"])}
            )
    return pd.DataFrame(rows)
