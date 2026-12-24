"""Схема и зафиксированные результаты декабрьского пилота.

Revision ID: 0003_research_results
Revises: 0002_admin_and_request_log
"""

import json
from collections.abc import Sequence
from pathlib import Path

import sqlalchemy as sa
from alembic import op

revision: str = "0003_research_results"
down_revision: str | None = "0002_admin_and_request_log"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    experiments = op.create_table(
        "experiments",
        sa.Column("id", sa.String(80), primary_key=True),
        sa.Column("backend", sa.String(12), nullable=False),
        sa.Column("profile", sa.String(80), nullable=False),
        sa.Column("role", sa.String(16), nullable=False),
        sa.Column("dataset_version", sa.String(64), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("duration_s", sa.Float(), nullable=False),
        sa.Column("drain_s", sa.Float(), nullable=False),
        sa.Column("replicas", sa.Integer(), nullable=True),
        sa.Column("kafka_partitions", sa.Integer(), nullable=True),
        sa.Column("scale_at_s", sa.Integer(), nullable=True),
        sa.Column("scale_to", sa.Integer(), nullable=True),
        sa.Column("metrics", sa.JSON(), nullable=False),
    )
    op.create_index("ix_experiments_backend", "experiments", ["backend"])
    op.create_index("ix_experiments_profile", "experiments", ["profile"])

    comparisons = op.create_table(
        "simulator_comparisons",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("run_id", sa.String(80), sa.ForeignKey("experiments.id"), nullable=False),
        sa.Column("profile", sa.String(80), nullable=False),
        sa.Column("role", sa.String(16), nullable=False),
        sa.Column("metric", sa.String(120), nullable=False),
        sa.Column("labels", sa.String(255), nullable=False),
        sa.Column("baseline", sa.JSON(), nullable=False),
        sa.Column("calibrated", sa.JSON(), nullable=False),
        sa.UniqueConstraint("run_id", "metric", "labels", name="uq_simulator_comparison_series"),
    )
    for column in ("run_id", "profile", "metric"):
        op.create_index(f"ix_simulator_comparisons_{column}", "simulator_comparisons", [column])

    snapshot = Path(__file__).resolve().parents[2] / "app/data/pilot_2026_12_24.json"
    data = json.loads(snapshot.read_text(encoding="utf-8"))
    op.bulk_insert(experiments, data["experiments"])
    op.bulk_insert(comparisons, data["comparisons"])


def downgrade() -> None:
    op.drop_table("simulator_comparisons")
    op.drop_table("experiments")
