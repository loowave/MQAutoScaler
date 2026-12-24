"""Признаки моделей: порядок колонок и общее преобразование.

Этот модуль импортируют и сервис, и скрипт обучения, поэтому порядок признаков
и преобразование у них гарантированно совпадают.
"""

import numpy as np
from numpy.typing import ArrayLike, NDArray

# Задача 1, прогноз перегрузки: 28 признаков по окнам до момента решения
# (как в ноутбуке exathlon_first_models.ipynb).
OVERLOAD_FEATURES: tuple[str, ...] = (
    "rho_mean_60",
    "rho_mean_120",
    "rho_mean_300",
    "rho_mean_600",
    "rho_rule_2min",
    "rho_max_120",
    "rho_trend",
    "stall_120",
    "queue_now",
    "queue_max_120",
    "queue_slope_300",
    "wait_rel_120",
    "in_ratio_60",
    "in_ratio_300",
    "in_trend",
    "out_in_ratio_120",
    "lag_batches",
    "lag_growth_120",
    "cpu_share_120",
    "cpu_share_delta",
    "exec_cpu_ratio",
    "node_cpu_max_120",
    "node_cpu_delta",
    "heap_delta_300",
    "gc_ratio",
    "n_exec",
    "n_exec_drop",
    "interval_s",
)

# Задача 2, причина сбоя: изменения метрик за 3 минуты после начала события
# относительно 10 минут до него.
CAUSE_SIGNALS: tuple[str, ...] = (
    "in_rate",
    "rho",
    "exec_cpu_cores",
    "cpu_share",
    "node_cpu_max",
    "exec_heap_gb",
    "exec_gc_s",
    "n_exec",
)
CAUSE_FEATURES: tuple[str, ...] = tuple(f"log2_{c}" for c in CAUSE_SIGNALS) + (
    "rho_after",
    "rho_after_max",
    "queue_after_max",
    "n_exec_drop",
    "n_exec_min_after",
    "missing_after",
    "no_input_share",
    "node_cpu_after",
)

CAUSES: tuple[str, ...] = (
    "bursty_input",
    "bursty_input_crash",
    "stalled_input",
    "cpu_contention",
    "executor_failure",
    "driver_failure",
)


def symlog(x: ArrayLike) -> NDArray[np.float64]:
    """sign(x)·log(1+|x|): сжимает большие отношения, сохраняя знак. NaN остаётся NaN."""
    arr = np.asarray(x, dtype=float)
    return np.sign(arr) * np.log1p(np.abs(arr))
