"""Таблицы базы данных (SQLAlchemy ORM)."""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import JSON, Boolean, DateTime, Float, ForeignKey, Integer, String, UniqueConstraint, false
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


class User(Base):
    """Пользователь, которому выдаётся JWT."""

    __tablename__ = "users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(50), unique=True, index=True)
    password_hash: Mapped[str] = mapped_column(String(255))
    is_admin: Mapped[bool] = mapped_column(Boolean, default=False, server_default=false())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Prediction(Base):
    """Одно обращение к POST /forward: вход, результат и время ответа модели."""

    __tablename__ = "predictions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    model_name: Mapped[str] = mapped_column(String(32), index=True)
    model_version: Mapped[str] = mapped_column(String(32))
    features: Mapped[dict[str, Any]] = mapped_column(JSON)
    probability: Mapped[float | None] = mapped_column(Float, nullable=True)
    alarm: Mapped[bool | None] = mapped_column(Boolean, nullable=True, index=True)
    predicted_cause: Mapped[str | None] = mapped_column(String(32), nullable=True, index=True)
    latency_ms: Mapped[float] = mapped_column(Float)


class RequestLog(Base):
    """Один HTTP-запрос к сервису: маршрут, код ответа и время ответа. Источник для GET /stats."""

    __tablename__ = "request_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    method: Mapped[str] = mapped_column(String(10))
    path: Mapped[str] = mapped_column(String(200), index=True)
    status_code: Mapped[int] = mapped_column(Integer)
    duration_ms: Mapped[float] = mapped_column(Float)


class Experiment(Base):
    """Воспроизводимый запуск стенда или эмулятора и его агрегированные метрики."""

    __tablename__ = "experiments"

    id: Mapped[str] = mapped_column(String(80), primary_key=True)
    backend: Mapped[str] = mapped_column(String(12), index=True)
    profile: Mapped[str] = mapped_column(String(80), index=True)
    role: Mapped[str] = mapped_column(String(16))
    dataset_version: Mapped[str] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(16))
    duration_s: Mapped[float] = mapped_column(Float)
    drain_s: Mapped[float] = mapped_column(Float)
    replicas: Mapped[int | None] = mapped_column(Integer, nullable=True)
    kafka_partitions: Mapped[int | None] = mapped_column(Integer, nullable=True)
    scale_at_s: Mapped[int | None] = mapped_column(Integer, nullable=True)
    scale_to: Mapped[int | None] = mapped_column(Integer, nullable=True)
    metrics: Mapped[list[dict[str, str | float]]] = mapped_column(JSON)


class SimulatorComparison(Base):
    """Парное сравнение исходного и откалиброванного эмулятора с одним прогоном стенда."""

    __tablename__ = "simulator_comparisons"
    __table_args__ = (UniqueConstraint("run_id", "metric", "labels", name="uq_simulator_comparison_series"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[str] = mapped_column(String(80), ForeignKey("experiments.id"), index=True)
    profile: Mapped[str] = mapped_column(String(80), index=True)
    role: Mapped[str] = mapped_column(String(16))
    metric: Mapped[str] = mapped_column(String(120), index=True)
    labels: Mapped[str] = mapped_column(String(255))
    baseline: Mapped[dict[str, int | float]] = mapped_column(JSON)
    calibrated: Mapped[dict[str, int | float]] = mapped_column(JSON)
