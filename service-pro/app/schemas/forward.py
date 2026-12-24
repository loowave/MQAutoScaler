"""Схемы POST /forward: вход и выход обеих моделей.

Модель выбирается полем `model`: "overload" (прогноз перегрузки) или "cause" (причина сбоя).
Pydantic по этому полю сам понимает, какую схему признаков проверять.
"""

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, JsonValue


class OverloadFeatures(BaseModel):
    """Признаки по окнам, заканчивающимся в момент решения. Неизвестные можно не передавать."""

    model_config = ConfigDict(extra="forbid")

    rho_mean_60: float = Field(ge=0, description="Средняя загрузка ρ за 1 минуту (время обработки пачки / интервал)")
    rho_mean_120: float | None = Field(default=None, ge=0, description="Средняя ρ за 2 минуты")
    rho_mean_300: float | None = Field(default=None, ge=0, description="Средняя ρ за 5 минут")
    rho_mean_600: float | None = Field(default=None, ge=0, description="Средняя ρ за 10 минут")
    rho_rule_2min: float = Field(ge=0, description="Меньшая из медиан ρ за каждую из двух последних минут")
    rho_max_120: float | None = Field(default=None, ge=0, description="Максимальная ρ за 2 минуты")
    rho_trend: float | None = Field(default=None, description="Рост ρ: среднее за 2 минуты минус среднее за 10")
    stall_120: float | None = Field(default=None, ge=0, le=1, description="1, если за 2 минуты была пачка дольше трёх интервалов")
    queue_now: float = Field(ge=0, description="Пачек в очереди сейчас")
    queue_max_120: float | None = Field(default=None, ge=0, description="Максимум очереди за 2 минуты")
    queue_slope_300: float | None = Field(default=None, description="Рост очереди за 5 минут, пачек в минуту")
    wait_rel_120: float | None = Field(default=None, ge=0, description="Ожидание пачки в очереди относительно интервала")
    in_ratio_60: float | None = Field(default=None, ge=0, description="Входной поток за минуту относительно обычного уровня")
    in_ratio_300: float | None = Field(default=None, ge=0, description="Входной поток за 5 минут относительно обычного уровня")
    in_trend: float | None = Field(default=None, description="Рост входного потока")
    out_in_ratio_120: float | None = Field(default=None, ge=0, description="Обработано / принято за 2 минуты")
    lag_batches: float | None = Field(default=None, description="Отставание (принято минус обработано) в пачках")
    lag_growth_120: float | None = Field(default=None, description="Рост отставания за 2 минуты, пачек в минуту")
    cpu_share_120: float | None = Field(default=None, ge=0, description="Доля времени задач на CPU за 2 минуты")
    cpu_share_delta: float | None = Field(default=None, description="Изменение доли времени на CPU")
    exec_cpu_ratio: float | None = Field(default=None, ge=0, description="CPU исполнителей относительно обычного")
    node_cpu_max_120: float | None = Field(default=None, ge=0, le=100, description="Загрузка самого загруженного узла, %")
    node_cpu_delta: float | None = Field(default=None, description="Рост загрузки узла, п. п.")
    heap_delta_300: float | None = Field(default=None, description="Рост памяти исполнителей за 5 минут, ГБ")
    gc_ratio: float | None = Field(default=None, ge=0, description="Сборка мусора относительно обычной")
    n_exec: float = Field(ge=0, description="Число активных исполнителей")
    n_exec_drop: float | None = Field(default=None, ge=0, description="Сколько исполнителей пропало за 10 минут")
    interval_s: float = Field(gt=0, description="Интервал между пачками, с")


class CauseFeatures(BaseModel):
    """«Почерк» события: изменения метрик за 3 минуты после начала относительно 10 минут до него."""

    model_config = ConfigDict(extra="forbid")

    log2_in_rate: float = Field(description="log2 изменения входного потока")
    log2_rho: float = Field(description="log2 изменения загрузки ρ")
    log2_exec_cpu_cores: float | None = Field(default=None, description="log2 изменения CPU исполнителей")
    log2_cpu_share: float | None = Field(default=None, description="log2 изменения доли времени на CPU")
    log2_node_cpu_max: float | None = Field(default=None, description="log2 изменения загрузки узла")
    log2_exec_heap_gb: float | None = Field(default=None, description="log2 изменения памяти")
    log2_exec_gc_s: float | None = Field(default=None, description="log2 изменения сборки мусора")
    log2_n_exec: float | None = Field(default=None, description="log2 изменения числа исполнителей")
    rho_after: float = Field(ge=0, description="Медиана ρ после начала события")
    rho_after_max: float | None = Field(default=None, ge=0, description="Максимум ρ после начала")
    queue_after_max: float = Field(ge=0, description="Максимум очереди после начала, пачек")
    n_exec_drop: float | None = Field(default=None, description="На сколько упало число исполнителей")
    n_exec_min_after: float | None = Field(default=None, ge=0, description="Минимум исполнителей после начала")
    missing_after: float = Field(ge=0, le=1, description="Доля секунд без метрик после начала")
    no_input_share: float | None = Field(default=None, ge=0, le=1, description="Доля секунд без входного потока")
    node_cpu_after: float | None = Field(default=None, ge=0, le=100, description="Загрузка узла после начала, %")


OVERLOAD_EXAMPLE: dict[str, JsonValue] = {
    "rho_mean_60": 3.2187,
    "rho_mean_120": 2.2035,
    "rho_mean_300": 1.0986,
    "rho_mean_600": 0.6105,
    "rho_rule_2min": 2.0275,
    "rho_max_120": 3.2981,
    "rho_trend": 1.5929,
    "stall_120": 1.0,
    "queue_now": 8.0,
    "queue_max_120": 8.0,
    "queue_slope_300": 1.6,
    "wait_rel_120": 1.6,
    "in_ratio_60": 0.3536,
    "in_ratio_300": 0.7809,
    "in_trend": -0.4274,
    "out_in_ratio_120": 0.9998,
    "lag_batches": 0.9991,
    "lag_growth_120": 0.0005,
    "cpu_share_120": 0.0333,
    "cpu_share_delta": -0.5511,
    "exec_cpu_ratio": 0.318,
    "node_cpu_max_120": 99.1708,
    "node_cpu_delta": 61.3577,
    "heap_delta_300": -2.6982,
    "gc_ratio": 0.7597,
    "n_exec": 2.0,
    "n_exec_drop": 0.0,
    "interval_s": 10.0,
}  # реальная точка Exathlon (прогон 8_3_200000_73, нехватка CPU) за несколько минут до перегрузки

CAUSE_EXAMPLE: dict[str, JsonValue] = {
    "log2_in_rate": 0.0329,
    "log2_rho": 0.4339,
    "log2_exec_cpu_cores": 0.0981,
    "log2_cpu_share": -0.2537,
    "log2_node_cpu_max": 1.4551,
    "log2_exec_heap_gb": -0.0864,
    "log2_exec_gc_s": 0.692,
    "log2_n_exec": 0.0,
    "rho_after": 0.8672,
    "rho_after_max": 1.0309,
    "queue_after_max": 1.0,
    "n_exec_drop": 0.0,
    "n_exec_min_after": 3.0,
    "missing_after": 0.0,
    "no_input_share": 0.0112,
    "node_cpu_after": 99.8,
}  # реальное событие Exathlon: нехватка CPU


class OverloadRequest(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"model": "overload", "features": OVERLOAD_EXAMPLE}]})

    model: Literal["overload"] = Field(description="Прогноз перегрузки на 5 минут вперёд")
    version: str | None = Field(default=None, description="Версия модели; по умолчанию текущая")
    features: OverloadFeatures


class CauseRequest(BaseModel):
    model_config = ConfigDict(json_schema_extra={"examples": [{"model": "cause", "features": CAUSE_EXAMPLE}]})

    model: Literal["cause"] = Field(description="Определение причины сбоя")
    version: str | None = Field(default=None, description="Версия модели; по умолчанию текущая")
    features: CauseFeatures


ForwardRequest = Annotated[OverloadRequest | CauseRequest, Field(discriminator="model")]


class OverloadPrediction(BaseModel):
    prediction_id: int = Field(description="Номер записи в истории")
    model: Literal["overload"]
    model_version: str
    probability: float = Field(ge=0, le=1, description="Оценка риска перегрузки (не калибрована как вероятность)")
    threshold: float = Field(description="Порог тревоги: при нём ложных тревог столько же, сколько у правила ρ > 0,9")
    alarm: bool = Field(description="Тревога: оценка не ниже порога")
    action: str = Field(description="Что делать автоскейлеру")
    latency_ms: float


class CauseProbability(BaseModel):
    cause: str
    probability: float = Field(ge=0, le=1)


class CausePrediction(BaseModel):
    prediction_id: int
    model: Literal["cause"]
    model_version: str
    cause: str = Field(description="Наиболее вероятная причина")
    action: str = Field(description="Рекомендуемая реакция")
    probabilities: list[CauseProbability] = Field(description="Вероятности всех причин, по убыванию")
    latency_ms: float


ForwardResponse = Annotated[OverloadPrediction | CausePrediction, Field(discriminator="model")]
