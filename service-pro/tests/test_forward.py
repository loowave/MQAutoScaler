import pytest


def test_overload_alarm_before_real_overload(client, overload_payload):
    """Основной сценарий: реальная точка Exathlon за несколько минут до перегрузки даёт тревогу."""
    response = client.post("/forward", json=overload_payload)
    assert response.status_code == 200
    body = response.json()
    assert body["model"] == "overload"
    assert 0 <= body["probability"] <= 1
    assert body["alarm"] is True
    assert body["probability"] >= body["threshold"]

    saved = client.get(f"/history/{body['prediction_id']}")
    assert saved.status_code == 200
    assert saved.json()["alarm"] is True


def test_overload_calm_point_no_alarm(client, calm_payload):
    body = client.post("/forward", json=calm_payload).json()
    assert body["alarm"] is False
    assert body["action"].startswith("Ничего не делать")


def test_optional_features_can_be_omitted(client):
    payload = {
        "model": "overload",
        "features": {"rho_mean_60": 0.4, "rho_rule_2min": 0.4, "queue_now": 0, "n_exec": 2, "interval_s": 10},
    }
    assert client.post("/forward", json=payload).status_code == 200


def test_cause(client, cause_payload):
    response = client.post("/forward", json=cause_payload)
    assert response.status_code == 200
    body = response.json()
    assert body["cause"] == "cpu_contention"
    probabilities = [p["probability"] for p in body["probabilities"]]
    assert probabilities == sorted(probabilities, reverse=True)
    assert abs(sum(probabilities) - 1) < 1e-6


@pytest.mark.parametrize(
    "mutate",
    [
        lambda p: p["features"].pop("queue_now"),  # нет обязательного признака
        lambda p: p["features"].update(queue_now=-1),  # отрицательная очередь
        lambda p: p["features"].update(queue_now="много"),  # не число
        lambda p: p["features"].update(typo_feature=1),  # лишнее поле (опечатка)
        lambda p: p.update(model="unknown"),  # неизвестная модель
    ],
)
def test_validation_errors_422(client, overload_payload, mutate):
    mutate(overload_payload)
    assert client.post("/forward", json=overload_payload).status_code == 422


def test_cause_features_with_overload_model_422(client, cause_payload):
    cause_payload["model"] = "overload"
    assert client.post("/forward", json=cause_payload).status_code == 422


def test_unknown_version_404(client, overload_payload):
    overload_payload["version"] = "9.9.9"
    assert client.post("/forward", json=overload_payload).status_code == 404
