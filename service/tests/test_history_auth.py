import time

import jwt
from fastapi.testclient import TestClient

from app.core.config import get_settings
from app.db.session import get_engine, get_sessionmaker
from app.main import create_app


def fill(client, overload_payload, calm_payload, cause_payload):
    for payload in (overload_payload, calm_payload, calm_payload, cause_payload, overload_payload):
        assert client.post("/forward", json=payload).status_code == 200


def test_history_pagination(client, overload_payload, calm_payload, cause_payload):
    fill(client, overload_payload, calm_payload, cause_payload)
    page = client.get("/history", params={"limit": 2, "offset": 2}).json()
    assert page["total"] == 5
    assert len(page["items"]) == 2
    ids = [item["id"] for item in client.get("/history").json()["items"]]
    assert ids == sorted(ids, reverse=True)  # сначала новые


def test_history_two_pages_without_gaps_or_repeats(client, overload_payload, calm_payload, cause_payload):
    fill(client, overload_payload, calm_payload, cause_payload)
    params = {"model": "overload"}  # сначала фильтр, потом страницы
    everything = client.get("/history", params={**params, "limit": 100}).json()
    first = client.get("/history", params={**params, "limit": 2, "offset": 0}).json()
    second = client.get("/history", params={**params, "limit": 2, "offset": 2}).json()
    assert everything["total"] == first["total"] == second["total"] == 4
    ids = [item["id"] for page in (first, second) for item in page["items"]]
    assert ids == [item["id"] for item in everything["items"]]  # без пропусков и повторов
    assert len(set(ids)) == 4


def test_history_empty_page_and_bad_pagination(client, overload_payload, calm_payload, cause_payload):
    fill(client, overload_payload, calm_payload, cause_payload)
    nothing = client.get("/history", params={"cause": "no_such_cause"}).json()
    assert nothing["total"] == 0
    assert nothing["items"] == []
    assert client.get("/history", params={"offset": 100}).json()["items"] == []
    for bad in ({"limit": 0}, {"limit": -1}, {"offset": -1}):
        assert client.get("/history", params=bad).status_code == 422


def test_history_filters(client, overload_payload, calm_payload, cause_payload):
    fill(client, overload_payload, calm_payload, cause_payload)
    assert client.get("/history", params={"model": "cause"}).json()["total"] == 1
    assert client.get("/history", params={"model": "overload", "alarm": True}).json()["total"] == 2
    assert client.get("/history", params={"cause": "cpu_contention"}).json()["total"] == 1
    assert client.get("/history", params={"limit": 0}).status_code == 422
    assert client.get("/history", params={"model": "bad"}).status_code == 422


def test_history_item_not_found(client):
    assert client.get("/history/999999").status_code == 404


def test_delete_requires_token(client, overload_payload):
    client.post("/forward", json=overload_payload)
    assert client.delete("/history").status_code == 401
    assert client.delete("/history", headers={"Authorization": "Bearer not-a-token"}).status_code == 401
    assert client.get("/history").json()["total"] == 1  # ничего не удалено


def test_expired_token_401(client, admin_token, overload_payload):
    client.post("/forward", json=overload_payload)
    settings = get_settings()
    expired = jwt.encode(
        {"sub": "admin", "exp": int(time.time()) - 60},
        settings.jwt_secret.get_secret_value(),
        algorithm=settings.jwt_algorithm,
    )
    response = client.delete("/history", headers={"Authorization": f"Bearer {expired}"})
    assert response.status_code == 401
    assert client.get("/history").json()["total"] == 1  # ничего не удалено


def test_clear_history_needs_admin_403(client, token, overload_payload):
    client.post("/forward", json=overload_payload)
    response = client.delete("/history", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 403
    assert client.get("/history").json()["total"] == 1  # ничего не удалено


def test_admin_clears_history(client, admin_token, overload_payload, cause_payload):
    client.post("/forward", json=overload_payload)
    client.post("/forward", json=cause_payload)
    auth = {"Authorization": f"Bearer {admin_token}"}
    assert client.delete("/history", params={"model": "cause"}, headers=auth).json() == {"deleted": 1}
    assert client.delete("/history", headers=auth).json() == {"deleted": 1}
    assert client.get("/history").json()["total"] == 0


def test_deletion_survives_restart(client, admin_token, overload_payload, cause_payload):
    client.post("/forward", json=overload_payload)
    client.post("/forward", json=cause_payload)
    auth = {"Authorization": f"Bearer {admin_token}"}
    assert client.delete("/history", params={"model": "cause"}, headers=auth).json() == {"deleted": 1}

    # «Перезапуск»: закрываем подключения, сбрасываем кеши и поднимаем приложение заново
    get_engine().dispose()
    for cached in (get_engine, get_sessionmaker, get_settings):
        cached.cache_clear()
    with TestClient(create_app()) as restarted:
        history = restarted.get("/history").json()
    assert history["total"] == 1
    assert history["items"][0]["model"] == "overload"


def test_user_deletes_one_record(client, token, overload_payload):
    item_id = client.post("/forward", json=overload_payload).json()["prediction_id"]
    auth = {"Authorization": f"Bearer {token}"}
    assert client.delete(f"/history/{item_id}", headers=auth).json() == {"deleted": 1}
    assert client.delete(f"/history/{item_id}", headers=auth).status_code == 404


def test_admin_role_from_environment(client):
    assert client.post("/auth/register", json={"username": "admin", "password": "password123"}).json()["is_admin"] is True
    assert client.post("/auth/register", json={"username": "user1", "password": "password123"}).json()["is_admin"] is False


def test_register_and_login(client):
    user = {"username": "nika", "password": "password123"}
    created = client.post("/auth/register", json=user)
    assert created.status_code == 201
    assert "password" not in created.json()
    assert client.post("/auth/register", json=user).status_code == 400
    assert client.post("/auth/token", data={"username": "nika", "password": "wrong-password"}).status_code == 401
    token = client.post("/auth/token", data=user)
    assert token.status_code == 200
    assert token.json()["token_type"] == "bearer"


def test_register_validation(client):
    assert client.post("/auth/register", json={"username": "ab", "password": "password123"}).status_code == 422
    assert client.post("/auth/register", json={"username": "nika", "password": "short"}).status_code == 422
