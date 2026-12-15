"""Реестр моделей: загрузка из models/ и предсказания."""

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np

from app.ml.features import CAUSE_FEATURES, OVERLOAD_FEATURES
from app.schemas.common import ModelInfo, ModelMetric
from app.schemas.forward import CauseFeatures, OverloadFeatures

# Реакция на причину сбоя взята из раздела 7 разведочного анализа (01_eda/exathlon_new.ipynb)
CAUSE_ACTIONS: dict[str, str] = {
    "bursty_input": "Добавить обработчики: вырос входящий поток",
    "bursty_input_crash": "Срочно добавить обработчики: поток растёт и система идёт к падению",
    "stalled_input": "Ресурсы не добавлять: вход остановился, проверить источник данных",
    "cpu_contention": "Перенести обработчики на другой узел: CPU занят посторонней нагрузкой",
    "executor_failure": "Поднять замену упавшему исполнителю",
    "driver_failure": "Перезапустить приложение: упал драйвер",
}
OVERLOAD_ACTIONS = {
    True: "Добавить ресурсы заранее: в ближайшие минуты ожидается перегрузка",
    False: "Ничего не делать: перегрузка не ожидается",
}


class ModelNotFoundError(LookupError):
    pass


@dataclass
class LoadedModel:
    info: ModelInfo
    estimator: Any  # sklearn Pipeline


class ModelRegistry:
    def __init__(self, models_dir: Path) -> None:
        registry = json.loads((models_dir / "registry.json").read_text(encoding="utf-8"))
        self._models: dict[tuple[str, str], LoadedModel] = {}
        self._current: dict[str, str] = {}
        for m in registry["models"]:
            info = ModelInfo(
                name=m["name"],
                version=m["version"],
                task=m["task"],
                algorithm=m["algorithm"],
                features=m["features"],
                classes=m["classes"],
                threshold=m["threshold"],
                trained_at=datetime.fromisoformat(m["trained_at"]),
                training_data=registry["training_data"],
                metrics=[ModelMetric(**x) for x in m["metrics"]],
            )
            self._models[(info.name, info.version)] = LoadedModel(info, joblib.load(models_dir / m["file"]))
            self._current[info.name] = info.version  # последняя версия в файле считается текущей

    def names(self) -> list[str]:
        return sorted(self._current)

    def all_models(self) -> list[ModelInfo]:
        return [m.info for m in self._models.values()]

    def get(self, name: str, version: str | None = None) -> LoadedModel:
        version = version or self._current.get(name)
        model = self._models.get((name, version or ""))
        if model is None:
            raise ModelNotFoundError(f"Модель {name} версии {version} не найдена")
        return model

    @staticmethod
    def _row(features: OverloadFeatures | CauseFeatures, order: tuple[str, ...]) -> np.ndarray:
        values = features.model_dump()
        return np.array([[np.nan if values[k] is None else values[k] for k in order]], dtype=float)

    def predict_overload(self, features: OverloadFeatures, version: str | None = None) -> tuple[LoadedModel, float, bool]:
        model = self.get("overload", version)
        probability = float(model.estimator.predict_proba(self._row(features, OVERLOAD_FEATURES))[0, 1])
        threshold = model.info.threshold if model.info.threshold is not None else 0.5
        return model, probability, probability >= threshold

    def predict_cause(self, features: CauseFeatures, version: str | None = None) -> tuple[LoadedModel, list[tuple[str, float]]]:
        model = self.get("cause", version)
        proba = model.estimator.predict_proba(self._row(features, CAUSE_FEATURES))[0]
        ranked = sorted(zip(model.estimator.classes_, proba, strict=True), key=lambda p: -p[1])
        return model, [(str(c), float(p)) for c, p in ranked]
