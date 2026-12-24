"""История предсказаний: выборка с фильтрами и пагинацией, удаление."""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from sqlalchemy import Select, delete, func, select
from sqlalchemy.orm import Session

from app.db.models import Prediction
from app.schemas.common import HistoryItem
from app.schemas.forward import CauseFeatures, OverloadFeatures


@dataclass
class HistoryFilter:
    model: str | None = None
    alarm: bool | None = None
    cause: str | None = None
    created_from: datetime | None = None
    created_to: datetime | None = None

    def apply[S: Select[*tuple[Any, ...]]](self, query: S) -> S:
        if self.model is not None:
            query = query.where(Prediction.model_name == self.model)
        if self.alarm is not None:
            query = query.where(Prediction.alarm == self.alarm)
        if self.cause is not None:
            query = query.where(Prediction.predicted_cause == self.cause)
        if self.created_from is not None:
            query = query.where(Prediction.created_at >= self.created_from)
        if self.created_to is not None:
            query = query.where(Prediction.created_at <= self.created_to)
        return query


def to_item(row: Prediction) -> HistoryItem:
    features = (OverloadFeatures if row.model_name == "overload" else CauseFeatures).model_validate(row.features)
    return HistoryItem(
        id=row.id,
        created_at=row.created_at,
        model=row.model_name,  # в базу пишутся только overload и cause
        model_version=row.model_version,
        probability=row.probability,
        alarm=row.alarm,
        cause=row.predicted_cause,
        latency_ms=row.latency_ms,
        features=features,
    )


def list_history(db: Session, flt: HistoryFilter, limit: int, offset: int) -> tuple[int, list[HistoryItem]]:
    total = db.scalar(flt.apply(select(func.count()).select_from(Prediction))) or 0
    rows = db.scalars(
        flt.apply(select(Prediction)).order_by(Prediction.created_at.desc(), Prediction.id.desc()).limit(limit).offset(offset)
    ).all()
    return total, [to_item(r) for r in rows]


def get_one(db: Session, prediction_id: int) -> Prediction | None:
    return db.get(Prediction, prediction_id)


def delete_history(db: Session, model: str | None) -> int:
    query = delete(Prediction)
    if model is not None:
        query = query.where(Prediction.model_name == model)
    result = db.execute(query)
    db.commit()
    return int(result.rowcount or 0)  # type: ignore[attr-defined]


def delete_one(db: Session, row: Prediction) -> None:
    db.delete(row)
    db.commit()
