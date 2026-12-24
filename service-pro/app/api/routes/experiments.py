from fastapi import APIRouter, HTTPException, Query, status

from app.api.deps import DbSession
from app.schemas.common import ErrorResponse
from app.schemas.research import Backend, ExperimentMetrics, ExperimentPage, Role
from app.services import research

router = APIRouter(prefix="/experiments", tags=["Эксперименты"])


@router.get("", response_model=ExperimentPage, summary="Запуски стенда и эмулятора")
def list_experiments(
    db: DbSession,
    backend: Backend | None = None,
    profile: str | None = None,
    role: Role | None = None,
    replicas: int | None = Query(default=None, ge=1),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> ExperimentPage:
    return research.list_experiments(db, backend, profile, role, replicas, limit, offset)


@router.get(
    "/{experiment_id}/metrics",
    response_model=ExperimentMetrics,
    summary="Итоговые метрики прогона",
    responses={404: {"model": ErrorResponse, "description": "Эксперимент не найден"}},
)
def get_metrics(experiment_id: str, db: DbSession) -> ExperimentMetrics:
    metrics = research.get_metrics(db, experiment_id)
    if metrics is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Эксперимент не найден")
    return metrics
