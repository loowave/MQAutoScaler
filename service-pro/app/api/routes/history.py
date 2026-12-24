from datetime import datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, HTTPException, Query, status

from app.api.deps import AdminUser, CurrentUser, DbSession
from app.schemas.common import DeleteResult, ErrorResponse, HistoryItem, HistoryPage
from app.services import history
from app.services.history import HistoryFilter

router = APIRouter(prefix="/history", tags=["История"])

ModelName = Literal["overload", "cause"]
Responses = dict[int | str, dict[str, Any]]
NOT_FOUND: Responses = {404: {"model": ErrorResponse, "description": "Запись не найдена"}}
NEED_TOKEN: Responses = {401: {"model": ErrorResponse, "description": "Нет токена или он недействителен"}}
NEED_ADMIN: Responses = {
    **NEED_TOKEN,
    403: {"model": ErrorResponse, "description": "Токен действителен, но нет роли администратора"},
}


@router.get("", response_model=HistoryPage, summary="История предсказаний с фильтрами и пагинацией")
def list_history(
    db: DbSession,
    model: Annotated[ModelName | None, Query(description="Только эта модель")] = None,
    alarm: Annotated[bool | None, Query(description="Только с тревогой или без (overload)")] = None,
    cause: Annotated[str | None, Query(description="Только эта причина (cause)")] = None,
    created_from: Annotated[datetime | None, Query(description="Не раньше, ISO 8601")] = None,
    created_to: Annotated[datetime | None, Query(description="Не позже, ISO 8601")] = None,
    limit: Annotated[int, Query(ge=1, le=100, description="Сколько записей вернуть")] = 20,
    offset: Annotated[int, Query(ge=0, description="Сколько записей пропустить")] = 0,
) -> HistoryPage:
    flt = HistoryFilter(model=model, alarm=alarm, cause=cause, created_from=created_from, created_to=created_to)
    total, items = history.list_history(db, flt, limit, offset)
    return HistoryPage(total=total, limit=limit, offset=offset, items=items)


@router.get("/{prediction_id}", response_model=HistoryItem, summary="Одна запись истории", responses=NOT_FOUND)
def get_history_item(prediction_id: int, db: DbSession) -> HistoryItem:
    row = history.get_one(db, prediction_id)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Запись {prediction_id} не найдена")
    return history.to_item(row)


@router.delete(
    "",
    response_model=DeleteResult,
    summary="Очистить историю (нужен JWT администратора)",
    responses=NEED_ADMIN,
)
def delete_history(
    db: DbSession,
    admin: AdminUser,
    model: Annotated[ModelName | None, Query(description="Удалить только записи этой модели")] = None,
) -> DeleteResult:
    return DeleteResult(deleted=history.delete_history(db, model))


@router.delete(
    "/{prediction_id}",
    response_model=DeleteResult,
    summary="Удалить одну запись (нужен JWT)",
    responses={**NEED_TOKEN, **NOT_FOUND},
)
def delete_history_item(prediction_id: int, db: DbSession, user: CurrentUser) -> DeleteResult:
    row = history.get_one(db, prediction_id)
    if row is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Запись {prediction_id} не найдена")
    history.delete_one(db, row)
    return DeleteResult(deleted=1)
