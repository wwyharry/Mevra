"""`evaluation` schema physical tables (Design Spec §6.14): long-horizon research data.

Shared conventions:
- `evaluation` is the research authority (Design Spec §6.1): task sets and run results
  must never be overwritten by subsequent experiments.
- No `scope_id` column (omitted in Design Spec §6.14 table definitions); cross-table
  foreign keys stay strictly within the `evaluation` schema.
- Reports must include sample sizes, failed tasks, missing results, order permutations,
  and costs (Design Spec §6.14).
"""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    Text,
    Uuid,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from agent_memory.infrastructure.db.base import Base, values_check

EVALUATION = "evaluation"


class TaskSet(Base):
    """`evaluation.task_sets`: immutable task-set versions and splits (Design Spec §6.14)."""

    __tablename__ = "task_sets"

    task_set_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    split_policy_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    source_manifest_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    __table_args__ = (
        values_check("ck_task_sets_version", "version >= 1"),
        # Immutable versioning (Design Spec §6.14): task sets must not be overwritten;
        # each (name, version) pair may exist only once.
        Index("uq_task_sets_name_version", "name", "version", unique=True),
        {"schema": EVALUATION},
    )


class TaskItem(Base):
    """`evaluation.task_items`: task items (Design Spec §6.14).

    Covers generation, support, retention, counterexample, adversarial, and
    order-permutation tasks.
    """

    __tablename__ = "task_items"

    task_item_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    task_set_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evaluation.task_sets.task_set_id", name="fk_task_items_task_set_id"),
        nullable=False,
    )
    split_type: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.14): ordinal starting value unspecified; conservatively allow >= 0.
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    task_payload_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    expected_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    dependencies_json: Mapped[Any] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        values_check("ck_task_items_ordinal", "ordinal >= 0"),
        {"schema": EVALUATION},
    )


class ExperimentRun(Base):
    """`evaluation.experiment_runs`: experiment run configuration (Design Spec §6.14).

    Records full algorithm identities and backend details.
    """

    __tablename__ = "experiment_runs"

    experiment_run_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    task_set_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "evaluation.task_sets.task_set_id", name="fk_experiment_runs_task_set_id"
        ),
        nullable=False,
    )
    run_kind: Mapped[str] = mapped_column(Text, nullable=False)
    agent_identity: Mapped[str] = mapped_column(Text, nullable=False)
    model_identity: Mapped[str] = mapped_column(Text, nullable=False)
    tool_versions_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    algorithm_identities_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    baseline_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    knowledge_seq: Mapped[int] = mapped_column(BigInteger, nullable=False)
    world_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    budget_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    seed: Mapped[int] = mapped_column(BigInteger, nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    __table_args__ = (
        values_check("ck_experiment_runs_baseline_seq", "baseline_seq > 0"),
        values_check("ck_experiment_runs_knowledge_seq", "knowledge_seq > 0"),
        {"schema": EVALUATION},
    )


class ExperimentResult(Base):
    """`evaluation.experiment_results`: succeeded/failed/undecidable results (Design Spec §6.14).

    Must retain all outcomes rather than storing only the best run.
    """

    __tablename__ = "experiment_results"

    result_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    experiment_run_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "evaluation.experiment_runs.experiment_run_id",
            name="fk_experiment_results_experiment_run_id",
        ),
        nullable=False,
    )
    task_item_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey("evaluation.task_items.task_item_id", name="fk_experiment_results_task_item_id"),
        nullable=False,
    )
    status: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.14): undecidable results may have no output reference; nullable.
    output_ref: Mapped[str | None] = mapped_column(Text, nullable=True)
    # Logical reference to core.judgment_snapshots; research authority avoids physical FKs to core.
    judgment_id: Mapped[uuid.UUID | None] = mapped_column(Uuid, nullable=True)
    metrics_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    # Populated on failure (Design Spec §6.14)
    failure_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
    cost_json: Mapped[Any] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        # One result per (experiment_run, task_item); missing results are represented by absent rows
        # (Design Spec §6.14).
        Index(
            "uq_experiment_results_experiment_run_id_task_item_id",
            "experiment_run_id",
            "task_item_id",
            unique=True,
        ),
        {"schema": EVALUATION},
    )


class MetricRecord(Base):
    """`evaluation.metrics`: aggregated metrics (Design Spec §6.14).

    Tracks utility, trust, stability, and cost.
    """

    __tablename__ = "metrics"

    metric_record_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    experiment_run_id: Mapped[uuid.UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "evaluation.experiment_runs.experiment_run_id",
            name="fk_metrics_experiment_run_id",
        ),
        nullable=False,
    )
    # Spec ambiguity (Design Spec §6.14): allowed panel values are not enumerated (description
    # includes stability and cost, unlike evolution.evaluation_metrics' utility/trust/invariant);
    # kept as open TEXT.
    panel: Mapped[str] = mapped_column(Text, nullable=False)
    metric_name: Mapped[str] = mapped_column(Text, nullable=False)
    # Spec ambiguity (Design Spec §6.14): metric precision unspecified; use unconstrained NUMERIC.
    value: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    sample_size: Mapped[int] = mapped_column(Integer, nullable=False)
    confidence_interval_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
    details_json: Mapped[Any] = mapped_column(JSONB, nullable=False)

    __table_args__ = (
        values_check("ck_metrics_sample_size", "sample_size >= 0"),
        {"schema": EVALUATION},
    )
