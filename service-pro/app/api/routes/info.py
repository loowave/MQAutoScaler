from fastapi import APIRouter, Response, status
from sqlalchemy import text

from app.api.deps import DbSession, Registry
from app.core.config import get_settings
from app.schemas.common import HealthResponse, InfoResponse, ModelSummary

router = APIRouter(tags=["Сервис"])

DESCRIPTION = (
    "ML-сервис проекта MQAutoScaler для автомасштабирования событийной платформы. "
    "Модель overload по метрикам за последние минуты предсказывает, начнётся ли перегрузка "
    "(рост очереди) в ближайшие 5 минут, чтобы ресурсы можно было добавить заранее. "
    "Модель cause по изменению метрик в начале сбоя определяет его причину и рекомендует реакцию. "
    "Обе модели основаны на логистической регрессии и обучены на датасете Exathlon. "
    "Исследовательское API предоставляет результаты прогонов Kafka/PostgreSQL и их сравнение с эмулятором."
)


@router.get("/info", response_model=InfoResponse, summary="Назначение сервиса и модели")
def info(registry: Registry) -> InfoResponse:
    settings = get_settings()
    return InfoResponse(
        service=settings.app_name,
        version=settings.app_version,
        description=DESCRIPTION,
        models=[ModelSummary(name=m.name, version=m.version, task=m.task) for m in registry.all_models()],
    )


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Готовность: база и модели",
    responses={503: {"model": HealthResponse, "description": "База недоступна или модели не загружены"}},
)
def health(db: DbSession, registry: Registry, response: Response) -> HealthResponse:
    try:
        db.execute(text("SELECT 1"))
        database = True
    except Exception:
        database = False
    models = registry.names()
    ok = database and bool(models)
    if not ok:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return HealthResponse(status="ok" if ok else "degraded", database=database, models_loaded=models)
