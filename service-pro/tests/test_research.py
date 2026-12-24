from app.db.models import Experiment, SimulatorComparison
from app.db.session import get_sessionmaker


def test_experiment_catalog(client):
    result = client.get("/experiments", params={"backend": "stand", "role": "validation", "limit": 2})
    assert result.status_code == 200
    body = result.json()
    assert body["total"] >= 6
    assert len(body["items"]) == 2
    for item in body["items"]:
        assert item["backend"] == "stand" and item["role"] == "validation"
        assert len(item["dataset_version"]) == 64
    second = client.get("/experiments", params={"backend": "stand", "role": "validation", "limit": 2, "offset": 2})
    assert second.json()["items"][0]["id"] != body["items"][0]["id"]


def test_experiment_metrics_real_run(client):
    body = client.get("/experiments/s1-steps-wide/metrics").json()
    assert body["experiment"]["replicas"] == 2
    metrics = {m["name"]: m["value"] for m in body["metrics"]}
    assert metrics["stored"] == 75000
    assert metrics["lost"] == 0
    assert metrics["mq:kafka_lag:max"] == 8704
    assert client.get("/experiments/nonexistent/metrics").status_code == 404


def test_comparison_pairs_the_same_profile_and_series(client):
    response = client.get("/models/compare", params={"profile": "steps-wide", "metric": "mq:kafka_lag"})
    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    row = body["items"][0]
    assert row["run_id"] == "s1-steps-wide"
    assert row["role"] == "fit"
    assert row["baseline"]["mae"] > 0
    assert row["calibrated"]["points"] == row["baseline"]["points"]
    assert client.get("/models/overload").status_code == 200


def test_research_validation_and_storage(client):
    assert client.get("/experiments?backend=invalid").status_code == 422
    assert client.get("/models/compare?limit=0").status_code == 422
    assert client.get("/models/compare?profile=unknown").json()["total"] == 0
    with get_sessionmaker()() as db:
        assert db.get(Experiment, "s1-steps-wide") is not None
        assert db.query(SimulatorComparison).count() == 101


def test_replica_matrix(client):
    assert client.get("/experiments").json()["total"] == 35
    for run_id, replicas, stored in (
        ("misha-steps-wide-n3", 3, 75000),
        ("misha-latency-ladder-n1", 1, 47895),
        ("misha-latency-ladder-n3", 3, 47895),
    ):
        body = client.get(f"/experiments/{run_id}/metrics").json()
        assert body["experiment"]["replicas"] == replicas
        values = {row["name"]: row["value"] for row in body["metrics"]}
        assert values["stored"] == stored
        assert values["lag_after_recovery"] == 0
