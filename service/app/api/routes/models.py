from fastapi import APIRouter, HTTPException, status

from app.api.deps import Registry
from app.schemas.common import ErrorResponse, ModelInfo
from app.services.registry import ModelNotFoundError

router = APIRouter(prefix="/models", tags=["Модели"])


@router.get("", response_model=list[ModelInfo], summary="Версии моделей и их метрики")
def list_models(registry: Registry) -> list[ModelInfo]:
    return registry.all_models()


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
