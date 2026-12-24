from fastapi import APIRouter, HTTPException, Query, status

from app.api.deps import DbSession, Registry
from app.schemas.common import ErrorResponse, ModelInfo
from app.schemas.research import ComparisonPage, Role
from app.services import research
from app.services.registry import ModelNotFoundError

router = APIRouter(prefix="/models", tags=["Модели"])


@router.get("", response_model=list[ModelInfo], summary="Версии моделей и их метрики")
def list_models(registry: Registry) -> list[ModelInfo]:
    return registry.all_models()


@router.get("/compare", response_model=ComparisonPage, summary="Стенд и эмулятор до и после калибровки")
def compare_models(
    db: DbSession,
    profile: str | None = None,
    role: Role | None = None,
    metric: str | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> ComparisonPage:
    return research.compare_models(db, profile, role, metric, limit, offset)


@router.get(
    "/{name}",
    response_model=ModelInfo,
    summary="Текущая версия одной модели",
    responses={404: {"model": ErrorResponse, "description": "Модель не найдена"}},
)
def get_model(name: str, registry: Registry) -> ModelInfo:
    try:
        return registry.get(name).info
    except ModelNotFoundError:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Модель {name} не найдена") from None
