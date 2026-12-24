"""Запросы к сохранённым экспериментам и результатам сравнения."""

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.db.models import Experiment, SimulatorComparison
from app.schemas.research import (
    Backend,
    ComparisonItem,
    ComparisonPage,
    ExperimentInfo,
    ExperimentMetric,
    ExperimentMetrics,
    ExperimentPage,
    Role,
)


def list_experiments(
    db: Session,
    backend: Backend | None,
    profile: str | None,
    role: Role | None,
    replicas: int | None,
    limit: int,
    offset: int,
) -> ExperimentPage:
    query = select(Experiment)
    if backend is not None:
        query = query.where(Experiment.backend == backend)
    if profile is not None:
        query = query.where(Experiment.profile == profile)
    if role is not None:
        query = query.where(Experiment.role == role)
    if replicas is not None:
        query = query.where(Experiment.replicas == replicas)
    total = db.scalar(select(func.count()).select_from(query.subquery())) or 0
    rows = db.scalars(query.order_by(Experiment.id).offset(offset).limit(limit))
    return ExperimentPage(total=total, limit=limit, offset=offset, items=[ExperimentInfo.model_validate(row) for row in rows])


def get_metrics(db: Session, experiment_id: str) -> ExperimentMetrics | None:
    experiment = db.get(Experiment, experiment_id)
    if experiment is None:
        return None
    return ExperimentMetrics(
        experiment=ExperimentInfo.model_validate(experiment),
        metrics=[ExperimentMetric.model_validate(metric) for metric in experiment.metrics],
    )


def compare_models(
    db: Session,
    profile: str | None,
    role: Role | None,
    metric: str | None,
    limit: int,
    offset: int,
) -> ComparisonPage:
    query = select(SimulatorComparison)
    if profile is not None:
        query = query.where(SimulatorComparison.profile == profile)
    if role is not None:
        query = query.where(SimulatorComparison.role == role)
    if metric is not None:
        query = query.where(SimulatorComparison.metric == metric)
    total = db.scalar(select(func.count()).select_from(query.subquery())) or 0
    rows = db.scalars(
        query.order_by(SimulatorComparison.profile, SimulatorComparison.metric, SimulatorComparison.id)
        .offset(offset)
        .limit(limit)
    )
    return ComparisonPage(total=total, limit=limit, offset=offset, items=[ComparisonItem.model_validate(row) for row in rows])
