from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext

from app.db.models import Base
from app.db.session import get_engine


def test_info(client):
    response = client.get("/info")
    assert response.status_code == 200
    body = response.json()
    assert "перегрузк" in body["description"]
    assert {m["name"] for m in body["models"]} == {"overload", "cause"}


def test_health(client):
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "database": True, "models_loaded": ["cause", "overload"]}


def test_docs_and_openapi(client):
    assert client.get("/docs").status_code == 200
    schema = client.get("/openapi.json").json()
    assert "/forward" in schema["paths"]
    assert "OAuth2PasswordBearer" in schema["components"]["securitySchemes"]


def test_migrations_match_models():
    """Миграции Alembic создают ровно ту схему, что описана в моделях SQLAlchemy."""
    with get_engine().connect() as connection:
        diff = compare_metadata(MigrationContext.configure(connection), Base.metadata)
    assert diff == []


def test_models_list(client):
    response = client.get("/models")
    assert response.status_code == 200
    models = {m["name"]: m for m in response.json()}
    assert set(models) == {"overload", "cause"}
    assert len(models["overload"]["features"]) == 28
    assert models["overload"]["threshold"] is not None
    assert any(m["name"] == "pr_auc" for m in models["overload"]["metrics"])


def test_model_not_found(client):
    assert client.get("/models/unknown").status_code == 404
