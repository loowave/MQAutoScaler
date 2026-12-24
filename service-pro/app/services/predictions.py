"""Бизнес-логика POST /forward: предсказание и запись в историю."""

import time

from sqlalchemy.orm import Session

from app.db.models import Prediction
from app.schemas.forward import (
    CausePrediction,
    CauseProbability,
    CauseRequest,
    OverloadPrediction,
    OverloadRequest,
)
from app.services.registry import CAUSE_ACTIONS, OVERLOAD_ACTIONS, ModelRegistry


def forward(
    request: OverloadRequest | CauseRequest, registry: ModelRegistry, db: Session
) -> OverloadPrediction | CausePrediction:
    started = time.perf_counter()
    if isinstance(request, OverloadRequest):
        model, probability, alarm = registry.predict_overload(request.features, request.version)
        latency = (time.perf_counter() - started) * 1000
        row = Prediction(
            model_name="overload",
            model_version=model.info.version,
            features=request.features.model_dump(),
            probability=probability,
            alarm=alarm,
            latency_ms=latency,
        )
        db.add(row)
        db.commit()
        db.refresh(row)
        return OverloadPrediction(
            prediction_id=row.id,
            model="overload",
            model_version=model.info.version,
            probability=probability,
            threshold=model.info.threshold if model.info.threshold is not None else 0.5,
            alarm=alarm,
            action=OVERLOAD_ACTIONS[alarm],
            latency_ms=round(latency, 3),
        )

    model, ranked = registry.predict_cause(request.features, request.version)
    latency = (time.perf_counter() - started) * 1000
    cause = ranked[0][0]
    row = Prediction(
        model_name="cause",
        model_version=model.info.version,
        features=request.features.model_dump(),
        predicted_cause=cause,
        latency_ms=latency,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return CausePrediction(
        prediction_id=row.id,
        model="cause",
        model_version=model.info.version,
        cause=cause,
        action=CAUSE_ACTIONS.get(cause, "Проверить вручную"),
        probabilities=[CauseProbability(cause=c, probability=p) for c, p in ranked],
        latency_ms=round(latency, 3),
    )
