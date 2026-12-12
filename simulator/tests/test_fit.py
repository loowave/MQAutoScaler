"""Parameter application, derived capacities and the coordinate-descent fit."""

from __future__ import annotations

import math
from pathlib import Path

import pytest

from mqsim.config import ConfigError, ExperimentConfig, NodeConfig, load_config
from mqsim.fit import (
    DerivedParameter,
    FitParameter,
    SearchSpace,
    apply_values,
    evaluate,
    fit,
    materialize_values,
    pilot_space,
    run_sim,
    ticks_for,
)

PILOT_DIR = Path(__file__).resolve().parents[1] / "examples" / "pilot"


def pilot_config():
    return load_config(*sorted(PILOT_DIR.glob("*.yaml")))


def ingest_space():
    return SearchSpace(
        parameters=(FitParameter("ingest", "base_ms", (2.0, 5.0, 10.0)),),
        derived=(
            DerivedParameter(
                "ingest",
                "capacity_per_instance_per_tick",
                lambda values: 2 * 1000.0 * 1.0 / values[("ingest", "base_ms")],
            ),
        ),
    )


def test_apply_values_keeps_the_declared_type():
    config = ExperimentConfig(
        nodes={
            "svc": NodeConfig(
                id="svc",
                type="http",
                params={"capacity_per_instance_per_tick": 200},
            )
        }
    )

    updated = apply_values(config, {("svc", "capacity_per_instance_per_tick"): 300.4})

    value = updated.nodes["svc"].params["capacity_per_instance_per_tick"]
    assert value == 300
    assert isinstance(value, int)
    # The input config is untouched.
    assert config.nodes["svc"].params["capacity_per_instance_per_tick"] == 200


def test_apply_values_rejects_unknown_nodes():
    with pytest.raises(ConfigError, match="unknown node"):
        apply_values(ExperimentConfig(), {("absent", "base_ms"): 1.0})


def test_pilot_space_covers_services_and_broker():
    space = pilot_space(pilot_config())

    keys = {parameter.key for parameter in space.parameters}
    assert ("ingest", "base_ms") in keys
    assert ("ingest", "queue_coefficient") in keys
    assert ("enricher", "base_ms") in keys
    assert ("postgres", "base_ms") in keys
    assert ("kafka", "produce_base_ms") in keys
    assert ("kafka", "produce_queue_coefficient") in keys
    assert ("kafka", "read_capacity_per_tick") in keys

    derived = {(item.node, item.param) for item in space.derived}
    assert ("ingest", "capacity_per_instance_per_tick") in derived
    assert ("postgres", "capacity_per_tick") in derived


def test_derived_capacity_follows_the_processing_time():
    space = pilot_space(pilot_config())

    values = materialize_values(
        space,
        {
            ("ingest", "base_ms"): 5.0,
            ("enricher", "base_ms"): 4.0,
            ("postgres", "base_ms"): 3.0,
        },
    )

    assert values[("ingest", "capacity_per_instance_per_tick")] == pytest.approx(200.0)
    assert values[("postgres", "capacity_per_tick")] == pytest.approx(1000 / 3)


def test_ticks_for_adds_the_drain_window():
    assert ticks_for(pilot_config()) == 120


def test_evaluate_returns_infinity_for_unbuildable_parameters():
    config = pilot_config()
    result = evaluate(
        config,
        [],
        {("ingest", "base_ms"): -1.0},
        ticks=2,
        metrics=["mq:http_inflight"],
    )

    assert result.score == math.inf
    assert result.comparisons == 0


def test_fit_recovers_the_parameter_that_produced_the_stand_run():
    config = pilot_config()
    space = ingest_space()
    truth = materialize_values(space, {("ingest", "base_ms"): 5.0})
    stand = run_sim(config, truth, ticks=10)

    result = fit(
        config,
        stand,
        space,
        ticks=10,
        metrics=["mq:http_inflight"],
        rounds=1,
    )

    assert result.best.values[("ingest", "base_ms")] == 5.0
    assert result.best.score == pytest.approx(0.0, abs=1e-12)
    # One initial evaluation plus one trial per non-initial grid value.
    assert len(result.history) == 3


def test_run_sim_exports_sim_records():
    config = pilot_config()
    space = ingest_space()
    records = run_sim(
        config, materialize_values(space, {("ingest", "base_ms"): 5.0}), ticks=2
    )

    assert records
    assert {record.backend for record in records} == {"sim"}
    assert {record.run_id for record in records} == {"sim"}
