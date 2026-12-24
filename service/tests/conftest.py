"""Тестовое окружение: временная SQLite, схема из миграций Alembic, клиент FastAPI."""

import os
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

# Настройки читаются при импорте приложения, поэтому окружение задаётся до импорта app
DB_FILE = Path(tempfile.mkdtemp()) / "test.db"
os.environ["DATABASE_URL"] = f"sqlite:///{DB_FILE}"
os.environ["JWT_SECRET"] = "test-secret-" + "x" * 32
os.environ["ADMIN_USERNAMES"] = "admin"

from alembic import command  # noqa: E402
from alembic.config import Config  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from sqlalchemy import delete  # noqa: E402

from app.db.models import Prediction, RequestLog, User  # noqa: E402
from app.db.session import get_sessionmaker  # noqa: E402
from app.main import app  # noqa: E402
from app.schemas.forward import CAUSE_EXAMPLE, OVERLOAD_EXAMPLE  # noqa: E402

SERVICE_ROOT = Path(__file__).resolve().parents[1]

CALM = {
    **OVERLOAD_EXAMPLE,
    "rho_mean_60": 0.3,
    "rho_mean_120": 0.3,
    "rho_mean_300": 0.3,
    "rho_mean_600": 0.3,
    "rho_rule_2min": 0.3,
    "rho_max_120": 0.35,
    "rho_trend": 0.0,
    "stall_120": 0.0,
    "queue_now": 0,
    "queue_max_120": 0,
    "queue_slope_300": 0,
    "wait_rel_120": 0.01,
    "node_cpu_max_120": 20,
    "node_cpu_delta": 0,
    "cpu_share_120": 0.9,
    "cpu_share_delta": 0,
    "exec_cpu_ratio": 1.0,
    "in_ratio_60": 1.0,
    "in_ratio_300": 1.0,
    "in_trend": 0,
}


@pytest.fixture(scope="session", autouse=True)
def migrated_db() -> Iterator[None]:
    cfg = Config(str(SERVICE_ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(SERVICE_ROOT / "migrations"))
    command.upgrade(cfg, "head")
    yield
    DB_FILE.unlink(missing_ok=True)


@pytest.fixture(autouse=True)
def clean_tables() -> Iterator[None]:
    yield
    with get_sessionmaker()() as session:
        session.execute(delete(Prediction))
        session.execute(delete(RequestLog))
        session.execute(delete(User))
        session.commit()


@pytest.fixture
def client() -> Iterator[TestClient]:
    with TestClient(app) as c:
        yield c


def _token(client: TestClient, username: str) -> str:
    client.post("/auth/register", json={"username": username, "password": "password123"})
    response = client.post("/auth/token", data={"username": username, "password": "password123"})
    return str(response.json()["access_token"])


@pytest.fixture
def token(client: TestClient) -> str:
    """Токен обычного пользователя."""
    return _token(client, "tester")


@pytest.fixture
def admin_token(client: TestClient) -> str:
    """Токен администратора: имя admin указано в ADMIN_USERNAMES."""
    return _token(client, "admin")


@pytest.fixture
def overload_payload() -> dict[str, Any]:
    return {"model": "overload", "features": dict(OVERLOAD_EXAMPLE)}


@pytest.fixture
def calm_payload() -> dict[str, Any]:
    return {"model": "overload", "features": dict(CALM)}


@pytest.fixture
def cause_payload() -> dict[str, Any]:
    return {"model": "cause", "features": dict(CAUSE_EXAMPLE)}
