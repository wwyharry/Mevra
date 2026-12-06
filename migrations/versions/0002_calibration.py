"""Calibration context mechanism (Design Spec §8.5 endnote, §19.6): core.calibration_contexts and samples.

- `core.calibration_contexts`: calibration contexts grouped by judgment type / topic / term class
  (§8.5 endnote), storing sample counts, mapping version, minimum sample threshold, and recalibration
  interval (configurable and versioned).
- `core.calibration_samples`: per-sample `(p_i, o_i)` rows required for Brier score (§19.6) and
  calibration curves; corrected outcomes link prior samples via `superseded_by_sample_id`, retaining
  historical samples for replay (§11.7).

Note: Design Spec §8.5 endnote explicitly names the calibration context table; the sample detail table
is an engineering requirement for per-sample (p, o) Brier/curve calculation, noted in the implementation
report under open items.

Revision ID: 0002
Revises: 0001
Create Date: 2026-11-28
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

#: Calibration context states (§8.5 endnote: fall back to NULL on insufficient
#: samples/drift; only active emits calibrated probability)
_CALIBRATION_STATES = (
    "'insufficient_samples', 'active', 'invalid_mapping', 'drifted', 'stale'"
)

#: Closed set of outcome statuses (domain.enums.OutcomeStatus, Design Spec §5.4)
_OUTCOME_STATUSES = "'hit', 'miss', 'partial', 'inconclusive', 'unverifiable'"


def upgrade() -> None:
    op.create_table(
        "calibration_contexts",
        sa.Column("calibration_context_id", sa.Uuid(), nullable=False),
        sa.Column("scope_id", sa.Uuid(), nullable=False),
        sa.Column("judgment_type", sa.Text(), nullable=False),
        sa.Column("topic_key", sa.Text(), nullable=False),
        sa.Column("term_class", sa.Text(), nullable=False),
        sa.Column("group_key", sa.Text(), nullable=False),
        sa.Column("policy_version", sa.Text(), nullable=False),
        sa.Column("min_samples", sa.Integer(), nullable=False),
        sa.Column("recalibration_seconds", sa.BigInteger(), nullable=False),
        sa.Column("mapping_version", sa.Text(), nullable=True),
        sa.Column("mapping_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("brier_score", sa.Numeric(8, 6), nullable=True),
        sa.Column("sample_count", sa.Integer(), nullable=False),
        sa.Column("hit_count", sa.Integer(), nullable=False),
        sa.Column("miss_count", sa.Integer(), nullable=False),
        sa.Column("partial_count", sa.Integer(), nullable=False),
        sa.Column("inconclusive_count", sa.Integer(), nullable=False),
        sa.Column("unverifiable_count", sa.Integer(), nullable=False),
        sa.Column("excluded_count", sa.Integer(), nullable=False),
        sa.Column("calibration_state", sa.Text(), nullable=False),
        sa.Column("last_calibrated_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("recalibrate_after", sa.DateTime(timezone=True), nullable=True),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint("min_samples > 0", name="ck_calibration_contexts_min_samples"),
        sa.CheckConstraint(
            "recalibration_seconds > 0", name="ck_calibration_contexts_recalibration_seconds"
        ),
        sa.CheckConstraint("sample_count >= 0", name="ck_calibration_contexts_sample_count"),
        sa.CheckConstraint(
            "hit_count >= 0 AND miss_count >= 0 AND partial_count >= 0"
            " AND inconclusive_count >= 0 AND unverifiable_count >= 0 AND excluded_count >= 0",
            name="ck_calibration_contexts_counts_nonneg",
        ),
        sa.CheckConstraint(
            "brier_score IS NULL OR (brier_score >= 0 AND brier_score <= 1)",
            name="ck_calibration_contexts_brier_score",
        ),
        sa.CheckConstraint(
            f"calibration_state IN ({_CALIBRATION_STATES})",
            name="ck_calibration_contexts_calibration_state",
        ),
        # Active contexts must carry a verified mapping version (§8.5 endnote: versioned mappings)
        sa.CheckConstraint(
            "calibration_state <> 'active' OR mapping_version IS NOT NULL",
            name="ck_calibration_contexts_active_mapping_version",
        ),
        sa.ForeignKeyConstraint(
            ["scope_id"],
            ["core.scopes.scope_id"],
            name="fk_calibration_contexts_scope_id",
        ),
        sa.PrimaryKeyConstraint(
            "calibration_context_id", name=op.f("pk_calibration_contexts")
        ),
        schema="core",
    )
    op.create_index(
        "uq_calibration_contexts_group_key",
        "calibration_contexts",
        ["group_key"],
        unique=True,
        schema="core",
    )
    op.create_index(
        "ix_calibration_contexts_scope_id_judgment_type",
        "calibration_contexts",
        ["scope_id", "judgment_type"],
        unique=False,
        schema="core",
    )

    op.create_table(
        "calibration_samples",
        sa.Column("calibration_sample_id", sa.Uuid(), nullable=False),
        sa.Column("calibration_context_id", sa.Uuid(), nullable=False),
        sa.Column("scope_id", sa.Uuid(), nullable=False),
        sa.Column("judgment_id", sa.Uuid(), nullable=False),
        sa.Column("plan_id", sa.Uuid(), nullable=False),
        sa.Column("outcome_id", sa.Uuid(), nullable=False),
        sa.Column("probability", sa.Numeric(6, 5), nullable=False),
        sa.Column("observed_value", sa.Numeric(2, 1), nullable=True),
        sa.Column("outcome_status", sa.Text(), nullable=False),
        sa.Column("is_eligible", sa.Boolean(), nullable=False),
        sa.Column("is_retrospective", sa.Boolean(), nullable=False),
        sa.Column("superseded_by_sample_id", sa.Uuid(), nullable=True),
        sa.Column("recorded_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "probability >= 0 AND probability <= 1", name="ck_calibration_samples_probability"
        ),
        sa.CheckConstraint(
            "observed_value IS NULL OR observed_value IN (0, 1)",
            name="ck_calibration_samples_observed_value",
        ),
        sa.CheckConstraint(
            f"outcome_status IN ({_OUTCOME_STATUSES})",
            name="ck_calibration_samples_outcome_status",
        ),
        sa.ForeignKeyConstraint(
            ["calibration_context_id"],
            ["core.calibration_contexts.calibration_context_id"],
            name="fk_calibration_samples_calibration_context_id",
        ),
        sa.ForeignKeyConstraint(
            ["scope_id"], ["core.scopes.scope_id"], name="fk_calibration_samples_scope_id"
        ),
        sa.ForeignKeyConstraint(
            ["judgment_id"],
            ["core.judgment_snapshots.judgment_id"],
            name="fk_calibration_samples_judgment_id",
        ),
        sa.ForeignKeyConstraint(
            ["plan_id"],
            ["core.verification_plans.plan_id"],
            name="fk_calibration_samples_plan_id",
        ),
        sa.ForeignKeyConstraint(
            ["outcome_id"],
            ["core.outcome_events.outcome_id"],
            name="fk_calibration_samples_outcome_id",
        ),
        sa.ForeignKeyConstraint(
            ["superseded_by_sample_id"],
            ["core.calibration_samples.calibration_sample_id"],
            name="fk_calibration_samples_superseded_by_sample_id",
        ),
        sa.PrimaryKeyConstraint("calibration_sample_id", name=op.f("pk_calibration_samples")),
        schema="core",
    )
    # At most one sample row per outcome (corrected outcomes append a new OutcomeEvent -> new sample, §11.7)
    op.create_index(
        "uq_calibration_samples_outcome_id",
        "calibration_samples",
        ["outcome_id"],
        unique=True,
        schema="core",
    )
    op.create_index(
        "ix_calibration_samples_context_id_recorded_at",
        "calibration_samples",
        ["calibration_context_id", "recorded_at"],
        unique=False,
        schema="core",
    )
    op.create_index(
        "ix_calibration_samples_judgment_id",
        "calibration_samples",
        ["judgment_id"],
        unique=False,
        schema="core",
    )


def downgrade() -> None:
    op.drop_index(
        "ix_calibration_samples_judgment_id", table_name="calibration_samples", schema="core"
    )
    op.drop_index(
        "ix_calibration_samples_context_id_recorded_at",
        table_name="calibration_samples",
        schema="core",
    )
    op.drop_index(
        "uq_calibration_samples_outcome_id", table_name="calibration_samples", schema="core"
    )
    op.drop_table("calibration_samples", schema="core")
    op.drop_index(
        "ix_calibration_contexts_scope_id_judgment_type",
        table_name="calibration_contexts",
        schema="core",
    )
    op.drop_index(
        "uq_calibration_contexts_group_key", table_name="calibration_contexts", schema="core"
    )
    op.drop_table("calibration_contexts", schema="core")
