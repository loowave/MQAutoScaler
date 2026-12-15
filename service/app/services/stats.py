"""Статистика вызовов: журнал запросов и сводка по нему для GET /stats."""

from collections import defaultdict
from datetime import datetime
from typing import Any

import numpy as np
from sqlalchemy import Select, func, select
from sqlalchemy.orm import Session

from app.db.models import Prediction, RequestLog
from app.db.session import get_sessionmaker
from app.schemas.common import CauseCount, EndpointStats, ModelCount, PredictionStats, StatsResponse

QUANTILES = (50, 90, 95, 99)


def log_request(method: str, path: str, status_code: int, duration_ms: float) -> None:
    """Пишет запрос в журнал отдельной сессией, чтобы не зависеть от сессии маршрута."""
    with get_sessionmaker()() as session:
        session.add(RequestLog(method=method, path=path, status_code=status_code, duration_ms=duration_ms))
        session.commit()


def _quantiles(values: list[float]) -> list[float]:
    return [round(float(q), 3) for q in np.percentile(values, QUANTILES)]


def collect(db: Session, since: datetime | None) -> StatsResponse:
    query = select(RequestLog.method, RequestLog.path, RequestLog.status_code, RequestLog.duration_ms)
    if since is not None:
        query = query.where(RequestLog.created_at >= since)
    groups: dict[tuple[str, str], list[tuple[int, float]]] = defaultdict(list)
    for method, path, code, duration in db.execute(query):
        groups[(method, path)].append((code, duration))

    endpoints = []
    for (method, path), rows in groups.items():
        durations = [d for _, d in rows]
        p50, p90, p95, p99 = _quantiles(durations)
        endpoints.append(
            EndpointStats(
                method=method,
                path=path,
                count=len(rows),
                errors=sum(code >= 400 for code, _ in rows),
                mean_ms=round(float(np.mean(durations)), 3),
                p50_ms=p50,
                p90_ms=p90,
                p95_ms=p95,
                p99_ms=p99,
            )
        )
    endpoints.sort(key=lambda e: (-e.count, e.path))
    total = sum(e.count for e in endpoints)
    errors = sum(e.errors for e in endpoints)
    return StatsResponse(
        since=since,
        total_requests=total,
        error_share=round(errors / total, 4) if total else 0.0,
        endpoints=endpoints,
        predictions=_prediction_stats(db, since),
    )


def _prediction_stats(db: Session, since: datetime | None) -> PredictionStats:
    def scoped[S: Select[*tuple[Any, ...]]](query: S) -> S:
        return query.where(Prediction.created_at >= since) if since is not None else query

    by_model = [
        ModelCount(model=m, count=c)
        for m, c in db.execute(scoped(select(Prediction.model_name, func.count()).group_by(Prediction.model_name)))
    ]
    causes = [
        CauseCount(cause=c, count=n)
        for c, n in db.execute(
            scoped(
                select(Prediction.predicted_cause, func.count())
                .where(Prediction.predicted_cause.is_not(None))
                .group_by(Prediction.predicted_cause)
            )
        )
    ]
    alarms = [bool(a) for (a,) in db.execute(scoped(select(Prediction.alarm).where(Prediction.alarm.is_not(None))))]
    latencies = [x for (x,) in db.execute(scoped(select(Prediction.latency_ms)))]
    p50, p95 = np.percentile(latencies, [50, 95]).round(3).tolist() if latencies else (None, None)
    return PredictionStats(
        total=sum(m.count for m in by_model),
        by_model=sorted(by_model, key=lambda m: m.model),
        alarm_share=round(sum(alarms) / len(alarms), 4) if alarms else None,
        causes=sorted(causes, key=lambda c: -c.count),
        model_latency_p50_ms=p50,
        model_latency_p95_ms=p95,
    )
