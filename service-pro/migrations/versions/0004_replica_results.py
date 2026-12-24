"""Добавить результаты трёх дополнительных опытов с числом реплик.

Revision ID: 0004_replica_results
Revises: 0003_research_results
"""

import json
from collections.abc import Sequence
from pathlib import Path

import sqlalchemy as sa
from alembic import op

revision: str = "0004_replica_results"
down_revision: str | None = "0003_research_results"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


RUN_IDS = ("misha-steps-wide-n3", "misha-latency-ladder-n1", "misha-latency-ladder-n3")


def upgrade() -> None:
    experiments = sa.table(
        "experiments",
        sa.column("id", sa.String(80)),
        sa.column("backend", sa.String(12)),
        sa.column("profile", sa.String(80)),
        sa.column("role", sa.String(16)),
        sa.column("dataset_version", sa.String(64)),
        sa.column("status", sa.String(16)),
        sa.column("duration_s", sa.Float()),
        sa.column("drain_s", sa.Float()),
        sa.column("replicas", sa.Integer()),
        sa.column("kafka_partitions", sa.Integer()),
        sa.column("scale_at_s", sa.Integer()),
        sa.column("scale_to", sa.Integer()),
        sa.column("metrics", sa.JSON()),
    )
    snapshot = Path(__file__).resolve().parents[2] / "app/data/replicas_2026_12_24.json"
    op.bulk_insert(experiments, json.loads(snapshot.read_text(encoding="utf-8")))


def downgrade() -> None:
    experiments = sa.table("experiments", sa.column("id", sa.String(80)))
    op.execute(experiments.delete().where(experiments.c.id.in_(RUN_IDS)))
