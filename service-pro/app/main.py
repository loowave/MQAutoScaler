"""Точка входа: uvicorn app.main:app"""

import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.concurrency import run_in_threadpool
from starlette.routing import Route

from app.api.routes import auth, experiments, forward, history, info, models, stats
from app.core.config import get_settings
from app.services.registry import ModelRegistry
from app.services.stats import log_request

logger = logging.getLogger(__name__)
NOT_LOGGED = {"/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"}

TAGS = [
    {"name": "Сервис", "description": "Назначение сервиса, проверка готовности и статистика вызовов"},
    {"name": "Предсказания", "description": "POST /forward: прогноз перегрузки или причина сбоя"},
    {"name": "История", "description": "Сохранённые предсказания. Удаление по JWT, полная очистка только администратором"},
    {"name": "Модели", "description": "Версии моделей и их метрики вне выборки"},
    {"name": "Эксперименты", "description": "Результаты реальных прогонов и эмуляции"},
    {"name": "Авторизация", "description": "Регистрация и выдача JWT. Нажмите Authorize и введите логин и пароль"},
]


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    app.state.registry = ModelRegistry(get_settings().models_dir)  # модели грузятся один раз при старте
    yield


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version=settings.app_version,
        description="Прогноз перегрузки и определение причины сбоя для автомасштабирования событийной платформы.",
        openapi_tags=TAGS,
        lifespan=lifespan,
    )
    for router in (info.router, stats.router, forward.router, history.router, models.router, experiments.router, auth.router):
        app.include_router(router)

    @app.middleware("http")
    async def record_timing(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        """Замеряет время ответа и пишет запрос в журнал для GET /stats."""
        started = time.perf_counter()
        response = await call_next(request)
        duration_ms = (time.perf_counter() - started) * 1000
        route = request.scope.get("route")
        path = route.path if isinstance(route, Route) else "<не найден>"  # шаблон маршрута, а не конкретный URL
        if request.url.path not in NOT_LOGGED:
            try:
                await run_in_threadpool(log_request, request.method, path, response.status_code, duration_ms)
            except Exception:  # журнал не должен ломать ответ клиенту
                logger.exception("не удалось записать запрос в журнал")
        return response

    return app


app = create_app()
