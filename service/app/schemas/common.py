"""Общие схемы: ошибки, сведения о сервисе, история, модели, авторизация."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.schemas.forward import CauseFeatures, OverloadFeatures


class ErrorResponse(BaseModel):
    detail: str


# ---------------------------------------------------------------- /info, /health
class ModelSummary(BaseModel):
    name: str
    version: str
    task: str


class InfoResponse(BaseModel):
    service: str
    version: str
    description: str
    models: list[ModelSummary]
    docs_url: str = "/docs"


class HealthResponse(BaseModel):
    status: Literal["ok", "degraded"]
    database: bool
    models_loaded: list[str]


# ---------------------------------------------------------------- /models
class ModelMetric(BaseModel):
    name: str
    value: float
    description: str


class ModelInfo(BaseModel):
    name: str
    version: str
    task: str
    algorithm: str
    features: list[str]
    classes: list[str]
    threshold: float | None
    trained_at: datetime
    training_data: str
    metrics: list[ModelMetric]


# ---------------------------------------------------------------- /history
class HistoryItem(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    created_at: datetime
    model: Literal["overload", "cause"]
    model_version: str
    probability: float | None = Field(description="Только для overload")
    alarm: bool | None = Field(description="Только для overload")
    cause: str | None = Field(description="Только для cause")
    latency_ms: float
    features: OverloadFeatures | CauseFeatures


class HistoryPage(BaseModel):
    total: int = Field(description="Сколько записей подходит под фильтр")
    limit: int
    offset: int
    items: list[HistoryItem]


class DeleteResult(BaseModel):
    deleted: int


# ---------------------------------------------------------------- /auth
class UserCreate(BaseModel):
    username: str = Field(min_length=3, max_length=50, pattern=r"^[A-Za-z0-9_.-]+$")
    password: str = Field(min_length=8, max_length=128)


class UserOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    username: str
    is_admin: bool = Field(description="Администратор может очищать всю историю")
    created_at: datetime


class Token(BaseModel):
    access_token: str
    token_type: Literal["bearer"] = "bearer"
    expires_in: int = Field(description="Срок жизни токена, с")


# ---------------------------------------------------------------- /stats
class EndpointStats(BaseModel):
    method: str
    path: str
    count: int
    errors: int = Field(description="Ответов с кодом 4xx и 5xx")
    mean_ms: float
    p50_ms: float
    p90_ms: float
    p95_ms: float
    p99_ms: float


class ModelCount(BaseModel):
    model: str
    count: int


class CauseCount(BaseModel):
    cause: str
    count: int


class PredictionStats(BaseModel):
    total: int
    by_model: list[ModelCount]
    alarm_share: float | None = Field(description="Доля прогнозов overload с тревогой")
    causes: list[CauseCount]
    model_latency_p50_ms: float | None = Field(description="Медиана времени работы самой модели")
    model_latency_p95_ms: float | None


class StatsResponse(BaseModel):
    since: datetime | None
    total_requests: int
    error_share: float = Field(description="Доля ответов с кодом 4xx и 5xx")
    endpoints: list[EndpointStats] = Field(description="По маршрутам, самые частые сверху")
    predictions: PredictionStats
