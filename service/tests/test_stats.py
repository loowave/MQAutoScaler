def test_stats_counts_calls_and_quantiles(client, overload_payload, cause_payload):
    for _ in range(3):
        client.post("/forward", json=overload_payload)
    client.post("/forward", json=cause_payload)
    client.post("/forward", json={"model": "overload", "features": {}})  # 422
    client.get("/history/999999")  # 404

    response = client.get("/stats")
    assert response.status_code == 200
    body = response.json()
    endpoints = {(e["method"], e["path"]): e for e in body["endpoints"]}

    forward = endpoints[("POST", "/forward")]
    assert forward["count"] == 5
    assert forward["errors"] == 1
    assert 0 < forward["p50_ms"] <= forward["p90_ms"] <= forward["p95_ms"] <= forward["p99_ms"]
    assert endpoints[("GET", "/history/{prediction_id}")]["errors"] == 1  # шаблон маршрута, а не конкретный id
    assert body["total_requests"] == 6  # сам запрос /stats ещё не записан
    assert body["error_share"] == round(2 / 6, 4)

    predictions = body["predictions"]
    assert predictions["total"] == 4
    assert {m["model"]: m["count"] for m in predictions["by_model"]} == {"cause": 1, "overload": 3}
    assert predictions["alarm_share"] == 1.0
    assert predictions["causes"] == [{"cause": "cpu_contention", "count": 1}]
    assert predictions["model_latency_p50_ms"] is not None


def test_stats_since_filter(client, overload_payload):
    client.post("/forward", json=overload_payload)
    body = client.get("/stats", params={"since": "2999-01-01T00:00:00"}).json()
    assert body["total_requests"] == 0
    assert body["predictions"]["total"] == 0


def test_docs_are_not_logged(client):
    client.get("/docs")
    client.get("/openapi.json")
    assert client.get("/stats").json()["total_requests"] == 0
