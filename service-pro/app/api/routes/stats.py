from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Query

from app.api.deps import DbSession
from app.schemas.common import StatsResponse
from app.services import stats

router = APIRouter(tags=["Сервис"])


@router.get("/stats", response_model=StatsResponse, summary="Статистика вызовов и квантили времени ответа")
def get_stats(
    db: DbSession,
    since: Annotated[datetime | None, Query(description="Учитывать запросы не раньше этого момента, ISO 8601")] = None,
) -> StatsResponse:
    return stats.collect(db, since)
