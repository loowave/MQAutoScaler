"""Типизированные ответы исследовательской части API."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

Backend = Literal["stand", "sim"]
Role = Literal["fit", "validation"]


class ExperimentInfo(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    backend: Backend
    profile: str
    role: Role
    dataset_version: str = Field(description="SHA-256 входного профиля нагрузки")
    status: Literal["completed"]
    duration_s: float
    drain_s: float
    replicas: int | None
    kafka_partitions: int | None
    scale_at_s: int | None
    scale_to: int | None


class ExperimentPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[ExperimentInfo]


class ExperimentMetric(BaseModel):
    name: str
    value: float
    unit: str


class ExperimentMetrics(BaseModel):
    experiment: ExperimentInfo
    metrics: list[ExperimentMetric]


class ComparisonMetrics(BaseModel):
    points: int = Field(ge=0)
    mae: float = Field(ge=0)
    rmse: float = Field(ge=0)
    bias: float
    max_abs: float = Field(ge=0)
    stand_mean: float
    sim_mean: float


class ComparisonItem(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    run_id: str
    profile: str
    role: Role
    metric: str
    labels: str
    baseline: ComparisonMetrics
    calibrated: ComparisonMetrics


class ComparisonPage(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[ComparisonItem]
