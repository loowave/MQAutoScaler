"""Config parsing for profile producers and latency dependencies."""

from __future__ import annotations

import pytest

from mqsim.config import ConfigError, build_experiment, load_config
from mqsim.producer import ProfileProducer


def write(tmp_path, name: str, text: str):
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


BASE = """
manager:
  tick: 1.0
interactions:
  publish:
    caused:
      - interaction: topic_write
  topic_write:
    caused:
      - interaction: topic_read
  topic_read:
    caused:
      - interaction: db_write
  db_write: {}
nodes:
  ingest:
    type: http
    params:
      capacity_per_instance_per_tick: 100
      downstream_interaction: topic_write
    resources:
      instances: 1
  kafka:
    type: kafka
    params:
      write_interaction: topic_write
      read_interaction: topic_read
  enricher:
    type: consumer
    params:
      capacity_per_instance_per_tick: 100
      downstream_interaction: db_write
    resources:
      instances: 1
  postgres:
    type: postgres
    params:
      capacity_per_tick: 100
edges:
  - from: ingest
    to: kafka
    interaction: topic_write
  - from: kafka
    to: enricher
    interaction: topic_read
  - from: enricher
    to: postgres
    interaction: db_write
"""


def config_with_profile(tmp_path, producer: str):
    write(tmp_path, "profiles/steps.csv", "10\n20\n")
    return write(
        tmp_path,
        "experiment.yaml",
        BASE + "\nproducers:\n" + producer,
    )


def test_profile_path_is_relative_to_the_declaring_file(tmp_path):
    path = config_with_profile(
        tmp_path,
        """  - id: load
    profile:
      path: profiles/steps.csv
      columns:
        - name: publish
          node: ingest
          interaction: publish
    batch_size: 5
""",
    )
    config = load_config(path)
    producer_config = config.producers[0]
    assert producer_config.profile is not None
    assert producer_config.profile.path.endswith("profiles/steps.csv")
    assert producer_config.targets[0].node == "ingest"

    built = build_experiment(config)
    producer = built.producer("load")
    assert isinstance(producer, ProfileProducer)
    assert producer.workload.ticks == 2
    assert producer.stop == pytest.approx(2.0)
    assert set(producer.receiver_nodes) == {"ingest"}


def test_profile_rejects_rate_and_stop(tmp_path):
    path = config_with_profile(
        tmp_path,
        """  - id: load
    rate: 10
    profile:
      path: profiles/steps.csv
      columns:
        - name: publish
          node: ingest
          interaction: publish
""",
    )
    with pytest.raises(ConfigError, match="takes its workload from the file"):
        load_config(path)


def test_profile_columns_must_target_distinct_inputs(tmp_path):
    path = config_with_profile(
        tmp_path,
        """  - id: load
    profile:
      path: profiles/steps.csv
      columns:
        - name: a
          node: ingest
          interaction: publish
        - name: b
          node: ingest
          interaction: publish
""",
    )
    with pytest.raises(ConfigError, match="distinct inputs"):
        load_config(path)


def test_missing_profile_file_is_a_config_error(tmp_path):
    path = config_with_profile(
        tmp_path,
        """  - id: load
    profile:
      path: profiles/absent.csv
      columns:
        - name: publish
          node: ingest
          interaction: publish
""",
    )
    config = load_config(path)
    with pytest.raises(ConfigError, match="cannot build producer"):
        build_experiment(config)


def test_latency_from_must_name_a_known_node(tmp_path):
    body = BASE.replace("    type: http\n", "    type: http\n    latency_from: nowhere\n")
    path = write(tmp_path, "experiment.yaml", body)
    with pytest.raises(ConfigError, match="latency_from names unknown node"):
        load_config(path)
