from typing import Annotated

from fastapi import APIRouter, Body, HTTPException, status

from app.api.deps import DbSession, Registry
from app.schemas.common import ErrorResponse
from app.schemas.forward import ForwardRequest, ForwardResponse
from app.services import predictions
from app.services.registry import ModelNotFoundError

router = APIRouter(tags=["Предсказания"])


@router.post(
    "/forward",
    response_model=ForwardResponse,
    summary="Предсказание выбранной модели",
    description=(
        "Поле `model` выбирает модель: `overload` даёт риск перегрузки в ближайшие 5 минут и решение о тревоге, "
        "`cause` даёт причину сбоя и рекомендуемую реакцию. Каждый вызов сохраняется в историю."
    ),
    responses={404: {"model": ErrorResponse, "description": "Указанная версия модели не найдена"}},
)
def forward(body: Annotated[ForwardRequest, Body()], db: DbSession, registry: Registry) -> ForwardResponse:
    try:
        return predictions.forward(body, registry, db)
    except ModelNotFoundError as err:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(err)) from None
