"""Initial schema: all physical tables across core/evolution/projection/ops/evaluation (Design Spec §6).

- Table structures match Design Spec §6.3-6.14 item-for-item; key constraints match the §6.15 checklist.
- Prerequisites: create the 5 schemas, extensions (vector, btree_gist), and the global ledger sequence
  ops.ledger_event_seq.
- Clean downgrade rollback: drops all objects and schemas (idempotent, repeatable upgrade/downgrade).

Revision ID: 0001
Revises:
Create Date: 2026-11-28
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from pgvector.sqlalchemy import Vector
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

#: Five domain schemas (Design Spec §6.1)
SCHEMAS = ("core", "evolution", "projection", "ops", "evaluation")

def upgrade() -> None:
    # --- Prerequisites: schemas, extensions, and ledger sequence (Design Spec §6.1, §5.1, §6.11) ---
    for schema in SCHEMAS:
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    # pgvector for embedding columns (§6.12); btree_gist for stability_policies EXCLUDE constraint (§6.11)
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")
    op.execute("CREATE EXTENSION IF NOT EXISTS btree_gist")
    # Global ledger sequence: default value source for core.domain_events.event_seq (§5.1, §6.7)
    op.execute("CREATE SEQUENCE IF NOT EXISTS ops.ledger_event_seq AS BIGINT")
    op.create_table('scopes',
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('parent_scope_id', sa.Uuid(), nullable=True),
    sa.Column('scope_type', sa.Text(), nullable=False),
    sa.Column('name', sa.Text(), nullable=False),
    sa.Column('policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("scope_type IN ('user', 'project', 'task')", name='ck_scopes_scope_type'),
    sa.CheckConstraint('created_event_seq > 0', name='ck_scopes_created_event_seq'),
    sa.ForeignKeyConstraint(['parent_scope_id'], ['core.scopes.scope_id'], name='fk_scopes_parent_scope_id'),
    sa.PrimaryKeyConstraint('scope_id', name=op.f('pk_scopes')),
    schema='core'
    )
    op.create_index('ix_scopes_parent_scope_id_scope_id', 'scopes', ['parent_scope_id', 'scope_id'], unique=False, schema='core')
    op.create_table('tombstones',
    sa.Column('tombstone_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_token', sa.Text(), nullable=False),
    sa.Column('deletion_type', sa.Text(), nullable=False),
    sa.Column('deleted_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('deletion_request_id', sa.Uuid(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.CheckConstraint("deletion_type IN ('artifact', 'source', 'scope', 'time_range', 'claim', 'target')", name='ck_tombstones_deletion_type'),
    sa.CheckConstraint('event_seq > 0', name='ck_tombstones_event_seq'),
    sa.PrimaryKeyConstraint('tombstone_id', name=op.f('pk_tombstones')),
    schema='core'
    )
    op.create_table('task_sets',
    sa.Column('task_set_id', sa.Uuid(), nullable=False),
    sa.Column('name', sa.Text(), nullable=False),
    sa.Column('version', sa.Integer(), nullable=False),
    sa.Column('split_policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('source_manifest_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('version >= 1', name='ck_task_sets_version'),
    sa.PrimaryKeyConstraint('task_set_id', name=op.f('pk_task_sets')),
    schema='evaluation'
    )
    op.create_index('uq_task_sets_name_version', 'task_sets', ['name', 'version'], unique=True, schema='evaluation')
    op.create_table('deletion_requests',
    sa.Column('deletion_request_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('requested_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('authorization_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('selector_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('deletion_policy', sa.Text(), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('backup_policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('approved_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('report_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.PrimaryKeyConstraint('deletion_request_id', name=op.f('pk_deletion_requests')),
    schema='ops'
    )
    op.create_table('idempotency_records',
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('operation', sa.Text(), nullable=False),
    sa.Column('idempotency_key', sa.Text(), nullable=False),
    sa.Column('request_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('state', sa.Text(), nullable=False),
    sa.Column('resource_ids_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('result_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=True),
    sa.Column('job_id', sa.Uuid(), nullable=True),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=True),
    sa.PrimaryKeyConstraint('scope_id', 'actor_id', 'operation', 'idempotency_key', name=op.f('pk_idempotency_records')),
    schema='ops'
    )
    op.create_table('jobs',
    sa.Column('job_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=True),
    sa.Column('job_type', sa.Text(), nullable=False),
    sa.Column('job_version', sa.Integer(), nullable=False),
    sa.Column('payload_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('priority', sa.Integer(), nullable=False),
    sa.Column('dedupe_key', sa.Text(), nullable=True),
    sa.Column('available_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('lease_owner', sa.Text(), nullable=True),
    sa.Column('lease_expires_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('heartbeat_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('fence_token', sa.BigInteger(), nullable=False),
    sa.Column('max_attempts', sa.Integer(), nullable=False),
    sa.Column('attempt_count', sa.Integer(), nullable=False),
    sa.Column('last_error_code', sa.Text(), nullable=True),
    sa.Column('correlation_id', sa.Uuid(), nullable=True),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("job_type IN ('artifact_parse', 'observation_extract', 'embedding_prepare', 'projection_catch_up', 'belief_recompute', 'verification_due', 'outcome_attribution', 'counterevidence_search', 'impact_analysis', 'shadow_build', 'shadow_destroy', 'evolution_evaluate', 'source_quarantine_propagate', 'delete_content', 'backup', 'restore_verify', 'retention_sweep', 'index_maintenance', 'observation_extract_retry')", name='ck_jobs_job_type'),
    sa.CheckConstraint("status IN ('queued', 'leased', 'running', 'succeeded', 'retry_wait', 'failed', 'dead', 'cancelled')", name='ck_jobs_status'),
    sa.CheckConstraint('attempt_count >= 0', name='ck_jobs_attempt_count'),
    sa.CheckConstraint('created_event_seq > 0', name='ck_jobs_created_event_seq'),
    sa.CheckConstraint('fence_token >= 0', name='ck_jobs_fence_token'),
    sa.CheckConstraint('job_version >= 1', name='ck_jobs_job_version'),
    sa.CheckConstraint('max_attempts >= 1', name='ck_jobs_max_attempts'),
    sa.PrimaryKeyConstraint('job_id', name=op.f('pk_jobs')),
    schema='ops',
    postgresql_with={'fillfactor': 90}
    )
    op.create_index('ix_jobs_job_type_status', 'jobs', ['job_type', 'status'], unique=False, schema='ops')
    op.create_index('ix_jobs_lease_expires_at', 'jobs', ['lease_expires_at'], unique=False, schema='ops')
    op.create_index('ix_jobs_status_available_at_priority_created_at', 'jobs', ['status', 'available_at', 'priority', 'created_at'], unique=False, schema='ops')
    op.create_index('uq_jobs_dedupe_key_active', 'jobs', ['dedupe_key'], unique=True, schema='ops', postgresql_where=sa.text("status IN ('queued', 'leased', 'running', 'retry_wait')"))
    op.create_table('ledger_checkpoints',
    sa.Column('checkpoint_name', sa.Text(), nullable=False),
    sa.Column('last_committed_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("checkpoint_name = 'canonical'", name='ck_ledger_checkpoints_checkpoint_name'),
    sa.CheckConstraint('last_committed_event_seq >= 0', name='ck_ledger_checkpoints_last_committed_event_seq'),
    sa.PrimaryKeyConstraint('checkpoint_name', name=op.f('pk_ledger_checkpoints')),
    schema='ops'
    )
    op.create_table('maintenance_locks',
    sa.Column('lock_name', sa.Text(), nullable=False),
    sa.Column('owner_id', sa.Text(), nullable=False),
    sa.Column('fence_token', sa.BigInteger(), nullable=False),
    sa.Column('acquired_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('heartbeat_at', sa.DateTime(timezone=True), nullable=True),
    sa.CheckConstraint('fence_token >= 0', name='ck_maintenance_locks_fence_token'),
    sa.PrimaryKeyConstraint('lock_name', name=op.f('pk_maintenance_locks')),
    schema='ops'
    )
    op.create_table('projection_checkpoints',
    sa.Column('projection_name', sa.Text(), nullable=False),
    sa.Column('projection_version', sa.Text(), nullable=False),
    sa.Column('last_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('last_event_id', sa.Uuid(), nullable=True),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('build_id', sa.Uuid(), nullable=False),
    sa.Column('source_schema_version', sa.Text(), nullable=False),
    sa.Column('algorithm_identity_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('validation_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.CheckConstraint('last_event_seq >= 0', name='ck_projection_checkpoints_last_event_seq'),
    sa.PrimaryKeyConstraint('projection_name', 'projection_version', name=op.f('pk_projection_checkpoints')),
    schema='ops'
    )
    op.create_table('retention_policies',
    sa.Column('policy_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=True),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('retention_days', sa.Integer(), nullable=False),
    sa.Column('audit_exempt_rule_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('policy_version', sa.Integer(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("target_type IN ('trace', 'context_package', 'idempotency', 'job_attempt', 'staging', 'shadow', 'export', 'backup')", name='ck_retention_policies_target_type'),
    sa.CheckConstraint('policy_version >= 1', name='ck_retention_policies_policy_version'),
    sa.CheckConstraint('retention_days >= 0', name='ck_retention_policies_retention_days'),
    sa.PrimaryKeyConstraint('policy_id', name=op.f('pk_retention_policies')),
    schema='ops'
    )
    op.create_table('context_packages',
    sa.Column('context_package_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('request_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('query_type', sa.Text(), nullable=False),
    sa.Column('knowledge_seq', sa.BigInteger(), nullable=False),
    sa.Column('world_as_of', sa.DateTime(timezone=True), nullable=True),
    sa.Column('consistency_mode', sa.Text(), nullable=False),
    sa.Column('package_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('package_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('projection_watermarks_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('token_count', sa.Integer(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=True),
    sa.CheckConstraint("consistency_mode IN ('canonical', 'read_your_writes', 'consistent_snapshot', 'bounded_stale')", name='ck_context_packages_consistency_mode'),
    sa.CheckConstraint('knowledge_seq > 0', name='ck_context_packages_knowledge_seq'),
    sa.CheckConstraint('token_count >= 0', name='ck_context_packages_token_count'),
    sa.PrimaryKeyConstraint('context_package_id', name=op.f('pk_context_packages')),
    schema='projection'
    )
    op.create_table('current_beliefs',
    sa.Column('projection_version', sa.Text(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('claim_id', sa.Uuid(), nullable=False),
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('belief_revision_id', sa.Uuid(), nullable=False),
    sa.Column('epistemic_status', sa.Text(), nullable=False),
    sa.Column('verification_status', sa.Text(), nullable=False),
    sa.Column('availability_status', sa.Text(), nullable=False),
    sa.Column('confidence', sa.Numeric(precision=6, scale=5), nullable=True),
    sa.Column('last_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('built_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("availability_status IN ('active', 'needs_review', 'quarantined', 'archived', 'deleting')", name='ck_current_beliefs_availability_status'),
    sa.CheckConstraint("epistemic_status IN ('unknown', 'supported', 'refuted', 'contested', 'unverifiable')", name='ck_current_beliefs_epistemic_status'),
    sa.CheckConstraint("verification_status IN ('unverified', 'partially_verified', 'verified', 'stale')", name='ck_current_beliefs_verification_status'),
    sa.CheckConstraint('confidence IS NULL OR (confidence >= 0 AND confidence <= 1)', name='ck_current_beliefs_confidence'),
    sa.CheckConstraint('last_event_seq > 0', name='ck_current_beliefs_last_event_seq'),
    sa.PrimaryKeyConstraint('projection_version', 'scope_id', 'claim_id', name=op.f('pk_current_beliefs')),
    schema='projection'
    )
    op.create_table('embeddings',
    sa.Column('projection_version', sa.Text(), nullable=False),
    sa.Column('embedding_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('target_version_id', sa.Uuid(), nullable=True),
    sa.Column('source_segment_id', sa.Uuid(), nullable=True),
    sa.Column('embedding_model', sa.Text(), nullable=False),
    sa.Column('model_revision', sa.Text(), nullable=False),
    sa.Column('dimensions', sa.Integer(), nullable=False),
    sa.Column('normalization_version', sa.Text(), nullable=False),
    sa.Column('vector', Vector(), nullable=False),
    sa.Column('content_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('last_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('dimensions > 0', name='ck_embeddings_dimensions'),
    sa.CheckConstraint('last_event_seq > 0', name='ck_embeddings_last_event_seq'),
    sa.PrimaryKeyConstraint('projection_version', 'embedding_id', name=op.f('pk_embeddings')),
    schema='projection'
    )
    op.create_index('ix_embeddings_projection_version_target_type_target_id', 'embeddings', ['projection_version', 'target_type', 'target_id'], unique=False, schema='projection')
    op.create_table('graph_edges',
    sa.Column('projection_version', sa.Text(), nullable=False),
    sa.Column('graph_edge_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('from_type', sa.Text(), nullable=False),
    sa.Column('from_id', sa.Uuid(), nullable=False),
    sa.Column('edge_type', sa.Text(), nullable=False),
    sa.Column('to_type', sa.Text(), nullable=False),
    sa.Column('to_id', sa.Uuid(), nullable=False),
    sa.Column('source_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('valid_range', postgresql.TSTZRANGE(), nullable=False),
    sa.Column('last_event_seq', sa.BigInteger(), nullable=False),
    sa.CheckConstraint('NOT isempty(valid_range)', name='ck_graph_edges_valid_range'),
    sa.CheckConstraint('last_event_seq > 0', name='ck_graph_edges_last_event_seq'),
    sa.CheckConstraint('source_event_seq > 0', name='ck_graph_edges_source_event_seq'),
    sa.PrimaryKeyConstraint('projection_version', 'graph_edge_id', name=op.f('pk_graph_edges')),
    schema='projection'
    )
    op.create_table('retrieval_traces',
    sa.Column('trace_id', sa.Uuid(), nullable=False),
    sa.Column('context_package_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('query_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('recall_plan_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('candidates_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('fusion_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('filter_results_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('expansion_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('budget_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('omissions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('timings_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('algorithm_versions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.PrimaryKeyConstraint('trace_id', name=op.f('pk_retrieval_traces')),
    schema='projection'
    )
    op.create_table('search_documents',
    sa.Column('projection_version', sa.Text(), nullable=False),
    sa.Column('search_document_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('target_version_id', sa.Uuid(), nullable=True),
    sa.Column('content_text', sa.Text(), nullable=False),
    sa.Column('normalized_text', sa.Text(), nullable=False),
    sa.Column('lexical_vector', postgresql.TSVECTOR(), nullable=False),
    sa.Column('tokenizer_version', sa.Text(), nullable=False),
    sa.Column('algorithm_identity', sa.Text(), nullable=False),
    sa.Column('source_segment_id', sa.Uuid(), nullable=True),
    sa.Column('availability_status', sa.Text(), nullable=False),
    sa.Column('valid_range', postgresql.TSTZRANGE(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('last_event_seq', sa.BigInteger(), nullable=False),
    sa.CheckConstraint("availability_status IN ('active', 'needs_review', 'quarantined', 'archived', 'deleting')", name='ck_search_documents_availability_status'),
    sa.CheckConstraint('NOT isempty(valid_range)', name='ck_search_documents_valid_range'),
    sa.CheckConstraint('last_event_seq > 0', name='ck_search_documents_last_event_seq'),
    sa.PrimaryKeyConstraint('projection_version', 'search_document_id', name=op.f('pk_search_documents')),
    schema='projection'
    )
    op.create_index('ix_search_documents_lexical_vector', 'search_documents', ['lexical_vector'], unique=False, schema='projection', postgresql_using='gin')
    op.create_index('ix_search_documents_projection_version_target_type_target_id', 'search_documents', ['projection_version', 'target_type', 'target_id'], unique=False, schema='projection')
    op.create_index('ix_search_documents_pv_scope_avail', 'search_documents', ['projection_version', 'scope_id', 'availability_status'], unique=False, schema='projection')
    op.create_table('summaries',
    sa.Column('summary_id', sa.Uuid(), nullable=False),
    sa.Column('projection_version', sa.Text(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('target_version_id', sa.Uuid(), nullable=True),
    sa.Column('summary_text', sa.Text(), nullable=False),
    sa.Column('summary_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('template_version', sa.Text(), nullable=False),
    sa.Column('model_identity', sa.Text(), nullable=False),
    sa.Column('source_manifest_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('coverage_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('omissions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('last_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('last_event_seq > 0', name='ck_summaries_last_event_seq'),
    sa.PrimaryKeyConstraint('summary_id', name=op.f('pk_summaries')),
    schema='projection'
    )
    op.create_index('ix_summaries_projection_version_target_type_target_id', 'summaries', ['projection_version', 'target_type', 'target_id'], unique=False, schema='projection')
    op.create_table('actors',
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('actor_type', sa.Text(), nullable=False),
    sa.Column('display_name', sa.Text(), nullable=False),
    sa.Column('external_key', sa.Text(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("actor_type IN ('user', 'agent', 'model', 'tool', 'automation')", name='ck_actors_actor_type'),
    sa.CheckConstraint('created_event_seq > 0', name='ck_actors_created_event_seq'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_actors_scope_id'),
    sa.PrimaryKeyConstraint('actor_id', name=op.f('pk_actors')),
    schema='core'
    )
    op.create_index('uq_actors_scope_id_actor_type_external_key', 'actors', ['scope_id', 'actor_type', 'external_key'], unique=True, schema='core')
    op.create_table('artifacts',
    sa.Column('artifact_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('artifact_type', sa.Text(), nullable=False),
    sa.Column('media_type', sa.Text(), nullable=False),
    sa.Column('sha256', sa.CHAR(length=64), nullable=False),
    sa.Column('size_bytes', sa.BigInteger(), nullable=False),
    sa.Column('storage_key', sa.Text(), nullable=False),
    sa.Column('encryption_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('original_name', sa.Text(), nullable=True),
    sa.Column('captured_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('parser_version', sa.Text(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("artifact_type IN ('file', 'message', 'tool_result', 'user_input', 'model_output', 'experiment_result')", name='ck_artifacts_artifact_type'),
    sa.CheckConstraint('event_seq > 0', name='ck_artifacts_event_seq'),
    sa.CheckConstraint('size_bytes >= 0', name='ck_artifacts_size_bytes'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_artifacts_scope_id'),
    sa.PrimaryKeyConstraint('artifact_id', name=op.f('pk_artifacts')),
    schema='core'
    )
    op.create_index('ix_artifacts_scope_id_sha256', 'artifacts', ['scope_id', 'sha256'], unique=False, schema='core')
    op.create_index('uq_artifacts_artifact_id_scope_id', 'artifacts', ['artifact_id', 'scope_id'], unique=True, schema='core')
    op.create_table('source_groups',
    sa.Column('source_group_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('group_method', sa.Text(), nullable=False),
    sa.Column('method_version', sa.Text(), nullable=False),
    sa.Column('confidence_label', sa.Text(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('created_event_seq > 0', name='ck_source_groups_created_event_seq'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_source_groups_scope_id'),
    sa.PrimaryKeyConstraint('source_group_id', name=op.f('pk_source_groups')),
    schema='core'
    )
    op.create_table('sources',
    sa.Column('source_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('source_type', sa.Text(), nullable=False),
    sa.Column('canonical_locator', sa.Text(), nullable=True),
    sa.Column('locator_fingerprint', sa.Text(), nullable=True),
    sa.Column('initial_trust_zone', sa.Text(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("initial_trust_zone IN ('user_confirmed', 'reproducible', 'private_material', 'external_untrusted', 'model_derived', 'quarantined')", name='ck_sources_initial_trust_zone'),
    sa.CheckConstraint("source_type IN ('user', 'document', 'web', 'conversation', 'tool', 'model', 'experiment')", name='ck_sources_source_type'),
    sa.CheckConstraint('created_event_seq > 0', name='ck_sources_created_event_seq'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_sources_scope_id'),
    sa.PrimaryKeyConstraint('source_id', name=op.f('pk_sources')),
    schema='core'
    )
    op.create_index('ix_sources_scope_id_locator_fingerprint', 'sources', ['scope_id', 'locator_fingerprint'], unique=False, schema='core')
    op.create_table('experiment_runs',
    sa.Column('experiment_run_id', sa.Uuid(), nullable=False),
    sa.Column('task_set_id', sa.Uuid(), nullable=False),
    sa.Column('run_kind', sa.Text(), nullable=False),
    sa.Column('agent_identity', sa.Text(), nullable=False),
    sa.Column('model_identity', sa.Text(), nullable=False),
    sa.Column('tool_versions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('algorithm_identities_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('baseline_seq', sa.BigInteger(), nullable=False),
    sa.Column('knowledge_seq', sa.BigInteger(), nullable=False),
    sa.Column('world_as_of', sa.DateTime(timezone=True), nullable=True),
    sa.Column('budget_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('seed', sa.BigInteger(), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.CheckConstraint('baseline_seq > 0', name='ck_experiment_runs_baseline_seq'),
    sa.CheckConstraint('knowledge_seq > 0', name='ck_experiment_runs_knowledge_seq'),
    sa.ForeignKeyConstraint(['task_set_id'], ['evaluation.task_sets.task_set_id'], name='fk_experiment_runs_task_set_id'),
    sa.PrimaryKeyConstraint('experiment_run_id', name=op.f('pk_experiment_runs')),
    schema='evaluation'
    )
    op.create_table('task_items',
    sa.Column('task_item_id', sa.Uuid(), nullable=False),
    sa.Column('task_set_id', sa.Uuid(), nullable=False),
    sa.Column('split_type', sa.Text(), nullable=False),
    sa.Column('ordinal', sa.Integer(), nullable=False),
    sa.Column('task_payload_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('expected_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('dependencies_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.CheckConstraint('ordinal >= 0', name='ck_task_items_ordinal'),
    sa.ForeignKeyConstraint(['task_set_id'], ['evaluation.task_sets.task_set_id'], name='fk_task_items_task_set_id'),
    sa.PrimaryKeyConstraint('task_item_id', name=op.f('pk_task_items')),
    schema='evaluation'
    )
    op.create_table('stability_policies',
    sa.Column('policy_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('policy_version', sa.Integer(), nullable=False),
    sa.Column('operator', sa.Text(), nullable=False),
    sa.Column('enter_thresholds_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('exit_thresholds_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('cooldown_seconds', sa.Integer(), nullable=False),
    sa.Column('max_revisions_per_window', sa.Integer(), nullable=False),
    sa.Column('oscillation_window_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('pin_policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('approval_policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('effective_range', postgresql.TSTZRANGE(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    postgresql.ExcludeConstraint((sa.column('scope_id'), '='), (sa.column('operator'), '='), (sa.column('effective_range'), '&&'), using='gist', name='ex_stability_policies_scope_id_operator_effective_range'),
    sa.CheckConstraint("operator IN ('annotate', 'link', 'revise', 'split', 'merge', 'generalize', 'specialize', 'retract', 'quarantine', 'archive', 'delete', 'promote', 'demote', 'reindex', 'recompose')", name='ck_stability_policies_operator'),
    sa.CheckConstraint('NOT isempty(effective_range)', name='ck_stability_policies_effective_range'),
    sa.CheckConstraint('cooldown_seconds >= 0', name='ck_stability_policies_cooldown_seconds'),
    sa.CheckConstraint('event_seq > 0', name='ck_stability_policies_event_seq'),
    sa.CheckConstraint('max_revisions_per_window >= 0', name='ck_stability_policies_max_revisions_per_window'),
    sa.CheckConstraint('policy_version >= 1', name='ck_stability_policies_policy_version'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_stability_policies_scope_id'),
    sa.PrimaryKeyConstraint('policy_id', name=op.f('pk_stability_policies')),
    schema='evolution'
    )
    op.create_table('deletion_items',
    sa.Column('deletion_item_id', sa.Uuid(), nullable=False),
    sa.Column('deletion_request_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_token', sa.Text(), nullable=False),
    sa.Column('storage_location', sa.Text(), nullable=True),
    sa.Column('action', sa.Text(), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('error_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('processed_at', sa.DateTime(timezone=True), nullable=True),
    sa.ForeignKeyConstraint(['deletion_request_id'], ['ops.deletion_requests.deletion_request_id'], name='fk_deletion_items_deletion_request_id'),
    sa.PrimaryKeyConstraint('deletion_item_id', name=op.f('pk_deletion_items')),
    schema='ops'
    )
    op.create_table('job_attempts',
    sa.Column('attempt_id', sa.Uuid(), nullable=False),
    sa.Column('job_id', sa.Uuid(), nullable=False),
    sa.Column('attempt_no', sa.Integer(), nullable=False),
    sa.Column('fence_token', sa.BigInteger(), nullable=False),
    sa.Column('worker_id', sa.Text(), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('heartbeat_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('finished_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('error_code', sa.Text(), nullable=True),
    sa.Column('error_detail_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('metrics_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.CheckConstraint('attempt_no >= 1', name='ck_job_attempts_attempt_no'),
    sa.CheckConstraint('fence_token >= 0', name='ck_job_attempts_fence_token'),
    sa.ForeignKeyConstraint(['job_id'], ['ops.jobs.job_id'], name='fk_job_attempts_job_id'),
    sa.PrimaryKeyConstraint('attempt_id', name=op.f('pk_job_attempts')),
    schema='ops',
    postgresql_with={'fillfactor': 90}
    )
    op.create_index('uq_job_attempts_job_id_attempt_no', 'job_attempts', ['job_id', 'attempt_no'], unique=True, schema='ops')
    op.create_index('uq_job_attempts_job_id_fence_token', 'job_attempts', ['job_id', 'fence_token'], unique=True, schema='ops')
    op.create_table('retention_runs',
    sa.Column('run_id', sa.Uuid(), nullable=False),
    sa.Column('policy_id', sa.Uuid(), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('scanned_count', sa.Integer(), nullable=False),
    sa.Column('deleted_count', sa.Integer(), nullable=False),
    sa.Column('exempt_count', sa.Integer(), nullable=False),
    sa.Column('failed_items_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.CheckConstraint('deleted_count >= 0', name='ck_retention_runs_deleted_count'),
    sa.CheckConstraint('exempt_count >= 0', name='ck_retention_runs_exempt_count'),
    sa.CheckConstraint('scanned_count >= 0', name='ck_retention_runs_scanned_count'),
    sa.ForeignKeyConstraint(['policy_id'], ['ops.retention_policies.policy_id'], name='fk_retention_runs_policy_id'),
    sa.PrimaryKeyConstraint('run_id', name=op.f('pk_retention_runs')),
    schema='ops'
    )
    op.create_table('package_item_refs',
    sa.Column('ref_id', sa.Uuid(), nullable=False),
    sa.Column('context_package_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('target_version_id', sa.Uuid(), nullable=True),
    sa.Column('item_role', sa.Text(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.ForeignKeyConstraint(['context_package_id'], ['projection.context_packages.context_package_id'], name='fk_package_item_refs_context_package_id'),
    sa.PrimaryKeyConstraint('ref_id', name=op.f('pk_package_item_refs')),
    schema='projection'
    )
    op.create_index('ix_package_item_refs_context_package_id', 'package_item_refs', ['context_package_id'], unique=False, schema='projection')
    op.create_index('ix_package_item_refs_target_type_target_id', 'package_item_refs', ['target_type', 'target_id'], unique=False, schema='projection')
    op.create_table('artifact_segments',
    sa.Column('segment_id', sa.Uuid(), nullable=False),
    sa.Column('artifact_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('segment_ordinal', sa.Integer(), nullable=False),
    sa.Column('locator_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('content_text', sa.Text(), nullable=True),
    sa.Column('content_sha256', sa.CHAR(length=64), nullable=False),
    sa.Column('normalization_version', sa.Text(), nullable=False),
    sa.Column('observed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_artifact_segments_event_seq'),
    sa.CheckConstraint('segment_ordinal >= 0', name='ck_artifact_segments_segment_ordinal'),
    sa.ForeignKeyConstraint(['artifact_id', 'scope_id'], ['core.artifacts.artifact_id', 'core.artifacts.scope_id'], name='fk_artifact_segments_artifact_id_scope_id'),
    sa.PrimaryKeyConstraint('segment_id', name=op.f('pk_artifact_segments')),
    schema='core'
    )
    op.create_index('uq_artifact_segments_artifact_id_seg_ordinal_sha256', 'artifact_segments', ['artifact_id', 'segment_ordinal', 'content_sha256'], unique=True, schema='core')
    op.create_table('claims',
    sa.Column('claim_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('subject_key', sa.Text(), nullable=False),
    sa.Column('claim_type', sa.Text(), nullable=False),
    sa.Column('created_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("claim_type IN ('fact', 'preference', 'hypothesis', 'instruction_candidate', 'identity_unresolved')", name='ck_claims_claim_type'),
    sa.CheckConstraint('created_event_seq > 0', name='ck_claims_created_event_seq'),
    sa.ForeignKeyConstraint(['created_by_actor_id'], ['core.actors.actor_id'], name='fk_claims_created_by_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_claims_scope_id'),
    sa.PrimaryKeyConstraint('claim_id', name=op.f('pk_claims')),
    schema='core'
    )
    op.create_index('ix_claims_scope_id_subject_key_claim_type', 'claims', ['scope_id', 'subject_key', 'claim_type'], unique=False, schema='core')
    op.create_index('uq_claims_claim_id_scope_id', 'claims', ['claim_id', 'scope_id'], unique=True, schema='core')
    op.create_table('domain_events',
    sa.Column('event_seq', sa.BigInteger(), server_default=sa.text("nextval('ops.ledger_event_seq')"), nullable=False),
    sa.Column('event_id', sa.Uuid(), nullable=False),
    sa.Column('event_type', sa.Text(), nullable=False),
    sa.Column('event_version', sa.Integer(), nullable=False),
    sa.Column('aggregate_type', sa.Text(), nullable=False),
    sa.Column('aggregate_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('occurred_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('correlation_id', sa.Uuid(), nullable=True),
    sa.Column('causation_id', sa.Uuid(), nullable=True),
    sa.Column('idempotency_key', sa.Text(), nullable=False),
    sa.Column('payload_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('payload_sha256', sa.CHAR(length=64), nullable=True),
    sa.Column('commit_kind', sa.Text(), nullable=False),
    sa.CheckConstraint("commit_kind IN ('normal', 'evolution', 'reversal', 'deletion')", name='ck_domain_events_commit_kind'),
    sa.CheckConstraint('event_seq > 0', name='ck_domain_events_event_seq'),
    sa.CheckConstraint('event_version >= 1', name='ck_domain_events_event_version'),
    sa.ForeignKeyConstraint(['actor_id'], ['core.actors.actor_id'], name='fk_domain_events_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_domain_events_scope_id'),
    sa.PrimaryKeyConstraint('event_seq', name=op.f('pk_domain_events')),
    sa.UniqueConstraint('event_id', name=op.f('uq_domain_events_event_id')),
    schema='core'
    )
    op.create_index('ix_domain_events_aggregate_type_aggregate_id_event_seq', 'domain_events', ['aggregate_type', 'aggregate_id', 'event_seq'], unique=False, schema='core')
    op.create_index('ix_domain_events_correlation_id', 'domain_events', ['correlation_id'], unique=False, schema='core')
    op.create_index('ix_domain_events_event_type_event_seq', 'domain_events', ['event_type', 'event_seq'], unique=False, schema='core')
    op.create_index('ix_domain_events_recorded_at_event_seq', 'domain_events', ['recorded_at', 'event_seq'], unique=False, schema='core')
    op.create_index('ix_domain_events_scope_id_event_seq', 'domain_events', ['scope_id', 'event_seq'], unique=False, schema='core')
    op.create_table('episodes',
    sa.Column('episode_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('episode_type', sa.Text(), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('ended_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('environment_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('agent_actor_id', sa.Uuid(), nullable=False),
    sa.Column('parent_episode_id', sa.Uuid(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_episodes_event_seq'),
    sa.ForeignKeyConstraint(['agent_actor_id'], ['core.actors.actor_id'], name='fk_episodes_agent_actor_id'),
    sa.ForeignKeyConstraint(['parent_episode_id'], ['core.episodes.episode_id'], name='fk_episodes_parent_episode_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_episodes_scope_id'),
    sa.PrimaryKeyConstraint('episode_id', name=op.f('pk_episodes')),
    schema='core'
    )
    op.create_table('patterns',
    sa.Column('pattern_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('pattern_type', sa.Text(), nullable=False),
    sa.Column('created_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('created_event_seq > 0', name='ck_patterns_created_event_seq'),
    sa.ForeignKeyConstraint(['created_by_actor_id'], ['core.actors.actor_id'], name='fk_patterns_created_by_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_patterns_scope_id'),
    sa.PrimaryKeyConstraint('pattern_id', name=op.f('pk_patterns')),
    schema='core'
    )
    op.create_table('pin_assertions',
    sa.Column('pin_assertion_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('previous_assertion_id', sa.Uuid(), nullable=True),
    sa.Column('pin_status', sa.Text(), nullable=False),
    sa.Column('reason', sa.Text(), nullable=False),
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("pin_status IN ('pinned', 'unpinned')", name='ck_pin_assertions_pin_status'),
    sa.CheckConstraint('event_seq > 0', name='ck_pin_assertions_event_seq'),
    sa.ForeignKeyConstraint(['actor_id'], ['core.actors.actor_id'], name='fk_pin_assertions_actor_id'),
    sa.ForeignKeyConstraint(['previous_assertion_id'], ['core.pin_assertions.pin_assertion_id'], name='fk_pin_assertions_previous_assertion_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_pin_assertions_scope_id'),
    sa.PrimaryKeyConstraint('pin_assertion_id', name=op.f('pk_pin_assertions')),
    sa.UniqueConstraint('previous_assertion_id', name=op.f('uq_pin_assertions_previous_assertion_id')),
    schema='core'
    )
    op.create_table('procedures',
    sa.Column('procedure_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('created_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('created_event_seq > 0', name='ck_procedures_created_event_seq'),
    sa.ForeignKeyConstraint(['created_by_actor_id'], ['core.actors.actor_id'], name='fk_procedures_created_by_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_procedures_scope_id'),
    sa.PrimaryKeyConstraint('procedure_id', name=op.f('pk_procedures')),
    schema='core'
    )
    op.create_table('source_assertions',
    sa.Column('source_assertion_id', sa.Uuid(), nullable=False),
    sa.Column('source_id', sa.Uuid(), nullable=False),
    sa.Column('previous_assertion_id', sa.Uuid(), nullable=True),
    sa.Column('trust_zone', sa.Text(), nullable=False),
    sa.Column('assertion_status', sa.Text(), nullable=False),
    sa.Column('reason', sa.Text(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("assertion_status IN ('active', 'withdrawn', 'quarantined')", name='ck_source_assertions_assertion_status'),
    sa.CheckConstraint("trust_zone IN ('user_confirmed', 'reproducible', 'private_material', 'external_untrusted', 'model_derived', 'quarantined')", name='ck_source_assertions_trust_zone'),
    sa.CheckConstraint('event_seq > 0', name='ck_source_assertions_event_seq'),
    sa.ForeignKeyConstraint(['previous_assertion_id'], ['core.source_assertions.source_assertion_id'], name='fk_source_assertions_previous_assertion_id'),
    sa.ForeignKeyConstraint(['source_id'], ['core.sources.source_id'], name='fk_source_assertions_source_id'),
    sa.PrimaryKeyConstraint('source_assertion_id', name=op.f('pk_source_assertions')),
    sa.UniqueConstraint('previous_assertion_id', name=op.f('uq_source_assertions_previous_assertion_id')),
    schema='core'
    )
    op.create_table('source_group_members',
    sa.Column('source_group_id', sa.Uuid(), nullable=False),
    sa.Column('source_id', sa.Uuid(), nullable=False),
    sa.Column('membership_role', sa.Text(), nullable=False),
    sa.Column('evidence_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_source_group_members_event_seq'),
    sa.ForeignKeyConstraint(['source_group_id'], ['core.source_groups.source_group_id'], name='fk_source_group_members_source_group_id'),
    sa.ForeignKeyConstraint(['source_id'], ['core.sources.source_id'], name='fk_source_group_members_source_id'),
    sa.PrimaryKeyConstraint('source_group_id', 'source_id', 'event_seq', name=op.f('pk_source_group_members')),
    schema='core'
    )
    op.create_table('source_revisions',
    sa.Column('source_revision_id', sa.Uuid(), nullable=False),
    sa.Column('source_id', sa.Uuid(), nullable=False),
    sa.Column('revision_no', sa.Integer(), nullable=False),
    sa.Column('artifact_id', sa.Uuid(), nullable=False),
    sa.Column('observed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('locator_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_source_revisions_event_seq'),
    sa.CheckConstraint('revision_no >= 1', name='ck_source_revisions_revision_no'),
    sa.ForeignKeyConstraint(['artifact_id'], ['core.artifacts.artifact_id'], name='fk_source_revisions_artifact_id'),
    sa.ForeignKeyConstraint(['source_id'], ['core.sources.source_id'], name='fk_source_revisions_source_id'),
    sa.PrimaryKeyConstraint('source_revision_id', name=op.f('pk_source_revisions')),
    schema='core'
    )
    op.create_index('uq_source_revisions_source_id_artifact_id', 'source_revisions', ['source_id', 'artifact_id'], unique=True, schema='core')
    op.create_index('uq_source_revisions_source_id_revision_no', 'source_revisions', ['source_id', 'revision_no'], unique=True, schema='core')
    op.create_table('transformation_lineage',
    sa.Column('lineage_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('output_type', sa.Text(), nullable=False),
    sa.Column('output_id', sa.Uuid(), nullable=False),
    sa.Column('input_type', sa.Text(), nullable=False),
    sa.Column('input_id', sa.Uuid(), nullable=False),
    sa.Column('transformation_type', sa.Text(), nullable=False),
    sa.Column('algorithm_or_model_version', sa.Text(), nullable=False),
    sa.Column('prompt_version', sa.Text(), nullable=True),
    sa.Column('parameters_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_transformation_lineage_event_seq'),
    sa.ForeignKeyConstraint(['actor_id'], ['core.actors.actor_id'], name='fk_transformation_lineage_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_transformation_lineage_scope_id'),
    sa.PrimaryKeyConstraint('lineage_id', name=op.f('pk_transformation_lineage')),
    schema='core'
    )
    op.create_index('ix_transformation_lineage_input_type_input_id', 'transformation_lineage', ['input_type', 'input_id'], unique=False, schema='core')
    op.create_index('ix_transformation_lineage_output_type_output_id', 'transformation_lineage', ['output_type', 'output_id'], unique=False, schema='core')
    op.create_table('experiment_results',
    sa.Column('result_id', sa.Uuid(), nullable=False),
    sa.Column('experiment_run_id', sa.Uuid(), nullable=False),
    sa.Column('task_item_id', sa.Uuid(), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('output_ref', sa.Text(), nullable=True),
    sa.Column('judgment_id', sa.Uuid(), nullable=True),
    sa.Column('metrics_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('failure_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('cost_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.ForeignKeyConstraint(['experiment_run_id'], ['evaluation.experiment_runs.experiment_run_id'], name='fk_experiment_results_experiment_run_id'),
    sa.ForeignKeyConstraint(['task_item_id'], ['evaluation.task_items.task_item_id'], name='fk_experiment_results_task_item_id'),
    sa.PrimaryKeyConstraint('result_id', name=op.f('pk_experiment_results')),
    schema='evaluation'
    )
    op.create_index('uq_experiment_results_experiment_run_id_task_item_id', 'experiment_results', ['experiment_run_id', 'task_item_id'], unique=True, schema='evaluation')
    op.create_table('metrics',
    sa.Column('metric_record_id', sa.Uuid(), nullable=False),
    sa.Column('experiment_run_id', sa.Uuid(), nullable=False),
    sa.Column('panel', sa.Text(), nullable=False),
    sa.Column('metric_name', sa.Text(), nullable=False),
    sa.Column('value', sa.Numeric(), nullable=False),
    sa.Column('sample_size', sa.Integer(), nullable=False),
    sa.Column('confidence_interval_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('details_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.CheckConstraint('sample_size >= 0', name='ck_metrics_sample_size'),
    sa.ForeignKeyConstraint(['experiment_run_id'], ['evaluation.experiment_runs.experiment_run_id'], name='fk_metrics_experiment_run_id'),
    sa.PrimaryKeyConstraint('metric_record_id', name=op.f('pk_metrics')),
    schema='evaluation'
    )
    op.create_table('proposals',
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('trigger_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('baseline_seq', sa.BigInteger(), nullable=False),
    sa.Column('baseline_manifest_id', sa.Uuid(), nullable=True),
    sa.Column('target_summary_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('risk_level', sa.Text(), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('rejection_criteria_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('candidate_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('dedupe_key', sa.Text(), nullable=False),
    sa.Column('created_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('created_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('current_run_id', sa.Uuid(), nullable=True),
    sa.CheckConstraint("risk_level IN ('R0', 'R1', 'R2', 'R3', 'R4')", name='ck_proposals_risk_level'),
    sa.CheckConstraint("status IN ('draft', 'proposed', 'validating', 'evaluation_pending', 'evaluating', 'approval_pending', 'approved', 'committing', 'active', 'rejected', 'failed', 'cancelled', 'superseded', 'reversal_pending', 'reversed')", name='ck_proposals_status'),
    sa.CheckConstraint('baseline_seq > 0', name='ck_proposals_baseline_seq'),
    sa.CheckConstraint('created_event_seq > 0', name='ck_proposals_created_event_seq'),
    sa.ForeignKeyConstraint(['created_by_actor_id'], ['core.actors.actor_id'], name='fk_proposals_created_by_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_proposals_scope_id'),
    sa.PrimaryKeyConstraint('proposal_id', name=op.f('pk_proposals')),
    schema='evolution'
    )
    op.create_index('ix_proposals_baseline_seq', 'proposals', ['baseline_seq'], unique=False, schema='evolution')
    op.create_index('ix_proposals_dedupe_key', 'proposals', ['dedupe_key'], unique=False, schema='evolution')
    op.create_index('ix_proposals_scope_id_status_risk_level', 'proposals', ['scope_id', 'status', 'risk_level'], unique=False, schema='evolution')
    op.create_table('claim_versions',
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('claim_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('version_no', sa.Integer(), nullable=False),
    sa.Column('content_text', sa.Text(), nullable=False),
    sa.Column('content_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('valid_range', postgresql.TSTZRANGE(), nullable=False),
    sa.Column('language', sa.Text(), nullable=False),
    sa.Column('content_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('change_reason', sa.Text(), nullable=False),
    sa.Column('based_on_version_id', sa.Uuid(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('NOT isempty(valid_range)', name='ck_claim_versions_valid_range'),
    sa.CheckConstraint('event_seq > 0', name='ck_claim_versions_event_seq'),
    sa.CheckConstraint('version_no >= 1', name='ck_claim_versions_version_no'),
    sa.ForeignKeyConstraint(['based_on_version_id'], ['core.claim_versions.claim_version_id'], name='fk_claim_versions_based_on_version_id'),
    sa.ForeignKeyConstraint(['claim_id', 'scope_id'], ['core.claims.claim_id', 'core.claims.scope_id'], name='fk_claim_versions_claim_id_scope_id'),
    sa.PrimaryKeyConstraint('claim_version_id', name=op.f('pk_claim_versions')),
    sa.UniqueConstraint('based_on_version_id', name=op.f('uq_claim_versions_based_on_version_id')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_claim_versions_event_seq')),
    schema='core'
    )
    op.create_index('ix_claim_versions_claim_id_version_no_desc', 'claim_versions', ['claim_id', sa.literal_column('version_no DESC')], unique=False, schema='core')
    op.create_index('ix_claim_versions_content_hash', 'claim_versions', ['content_hash'], unique=False, schema='core')
    op.create_index('ix_claim_versions_valid_range', 'claim_versions', ['valid_range'], unique=False, schema='core', postgresql_using='gist')
    op.create_index('uq_claim_versions_claim_id_version_no', 'claim_versions', ['claim_id', 'version_no'], unique=True, schema='core')
    op.create_table('judgment_snapshots',
    sa.Column('judgment_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('episode_id', sa.Uuid(), nullable=True),
    sa.Column('judgment_type', sa.Text(), nullable=False),
    sa.Column('statement_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('knowledge_seq', sa.BigInteger(), nullable=False),
    sa.Column('world_as_of', sa.DateTime(timezone=True), nullable=True),
    sa.Column('context_package_id', sa.Uuid(), nullable=True),
    sa.Column('audit_complete', sa.Boolean(), nullable=False),
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('judged_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_judgment_snapshots_event_seq'),
    sa.CheckConstraint('knowledge_seq > 0', name='ck_judgment_snapshots_knowledge_seq'),
    sa.ForeignKeyConstraint(['actor_id'], ['core.actors.actor_id'], name='fk_judgment_snapshots_actor_id'),
    sa.ForeignKeyConstraint(['episode_id'], ['core.episodes.episode_id'], name='fk_judgment_snapshots_episode_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_judgment_snapshots_scope_id'),
    sa.PrimaryKeyConstraint('judgment_id', name=op.f('pk_judgment_snapshots')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_judgment_snapshots_event_seq')),
    schema='core'
    )
    op.create_table('observations',
    sa.Column('observation_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('episode_id', sa.Uuid(), nullable=True),
    sa.Column('subject_key', sa.Text(), nullable=True),
    sa.Column('observation_type', sa.Text(), nullable=False),
    sa.Column('content_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('observed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('source_segment_id', sa.Uuid(), nullable=True),
    sa.Column('generated_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_observations_event_seq'),
    sa.ForeignKeyConstraint(['episode_id'], ['core.episodes.episode_id'], name='fk_observations_episode_id'),
    sa.ForeignKeyConstraint(['generated_by_actor_id'], ['core.actors.actor_id'], name='fk_observations_generated_by_actor_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_observations_scope_id'),
    sa.ForeignKeyConstraint(['source_segment_id'], ['core.artifact_segments.segment_id'], name='fk_observations_source_segment_id'),
    sa.PrimaryKeyConstraint('observation_id', name=op.f('pk_observations')),
    schema='core'
    )
    op.create_index('ix_observations_scope_id_subject_key_observed_at', 'observations', ['scope_id', 'subject_key', 'observed_at'], unique=False, schema='core')
    op.create_index('ix_observations_source_segment_id', 'observations', ['source_segment_id'], unique=False, schema='core')
    op.create_table('pattern_versions',
    sa.Column('pattern_version_id', sa.Uuid(), nullable=False),
    sa.Column('pattern_id', sa.Uuid(), nullable=False),
    sa.Column('version_no', sa.Integer(), nullable=False),
    sa.Column('statement_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('observation_coverage_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('claimed_coverage_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('unknown_regions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('exceptions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('valid_range', postgresql.TSTZRANGE(), nullable=False),
    sa.Column('based_on_version_id', sa.Uuid(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('NOT isempty(valid_range)', name='ck_pattern_versions_valid_range'),
    sa.CheckConstraint('event_seq > 0', name='ck_pattern_versions_event_seq'),
    sa.CheckConstraint('version_no >= 1', name='ck_pattern_versions_version_no'),
    sa.ForeignKeyConstraint(['based_on_version_id'], ['core.pattern_versions.pattern_version_id'], name='fk_pattern_versions_based_on_version_id'),
    sa.ForeignKeyConstraint(['pattern_id'], ['core.patterns.pattern_id'], name='fk_pattern_versions_pattern_id'),
    sa.PrimaryKeyConstraint('pattern_version_id', name=op.f('pk_pattern_versions')),
    sa.UniqueConstraint('based_on_version_id', name=op.f('uq_pattern_versions_based_on_version_id')),
    schema='core'
    )
    op.create_index('uq_pattern_versions_pattern_id_version_no', 'pattern_versions', ['pattern_id', 'version_no'], unique=True, schema='core')
    op.create_table('procedure_versions',
    sa.Column('procedure_version_id', sa.Uuid(), nullable=False),
    sa.Column('procedure_id', sa.Uuid(), nullable=False),
    sa.Column('version_no', sa.Integer(), nullable=False),
    sa.Column('based_on_version_id', sa.Uuid(), nullable=True),
    sa.Column('preconditions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('required_tools_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('steps_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('expected_outcome_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('completion_criteria_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('contraindications_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('failure_handling_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('stop_conditions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('human_checkpoints_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('permission_ceiling_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('compatible_environment_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('promotion_level', sa.Text(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("promotion_level IN ('candidate', 'shadow_only', 'scope_default', 'approved_reuse', 'demoted', 'quarantined')", name='ck_procedure_versions_promotion_level'),
    sa.CheckConstraint('event_seq > 0', name='ck_procedure_versions_event_seq'),
    sa.CheckConstraint('version_no >= 1', name='ck_procedure_versions_version_no'),
    sa.ForeignKeyConstraint(['based_on_version_id'], ['core.procedure_versions.procedure_version_id'], name='fk_procedure_versions_based_on_version_id'),
    sa.ForeignKeyConstraint(['procedure_id'], ['core.procedures.procedure_id'], name='fk_procedure_versions_procedure_id'),
    sa.PrimaryKeyConstraint('procedure_version_id', name=op.f('pk_procedure_versions')),
    sa.UniqueConstraint('based_on_version_id', name=op.f('uq_procedure_versions_based_on_version_id')),
    schema='core'
    )
    op.create_index('uq_procedure_versions_procedure_id_version_no', 'procedure_versions', ['procedure_id', 'version_no'], unique=True, schema='core')
    op.create_table('approvals',
    sa.Column('approval_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('decision', sa.Text(), nullable=False),
    sa.Column('actor_id', sa.Uuid(), nullable=False),
    sa.Column('approved_risk_level', sa.Text(), nullable=False),
    sa.Column('approved_candidate_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('conditions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('reason', sa.Text(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("approved_risk_level IN ('R0', 'R1', 'R2', 'R3', 'R4')", name='ck_approvals_approved_risk_level'),
    sa.CheckConstraint("decision IN ('approved', 'rejected', 'scope_reduced', 'changes_requested')", name='ck_approvals_decision'),
    sa.CheckConstraint('event_seq > 0', name='ck_approvals_event_seq'),
    sa.ForeignKeyConstraint(['actor_id'], ['core.actors.actor_id'], name='fk_approvals_actor_id'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_approvals_proposal_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_approvals_scope_id'),
    sa.PrimaryKeyConstraint('approval_id', name=op.f('pk_approvals')),
    schema='evolution'
    )
    op.create_table('evolution_events',
    sa.Column('evolution_event_id', sa.Uuid(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('commit_kind', sa.Text(), nullable=False),
    sa.Column('approved_by_actor_id', sa.Uuid(), nullable=True),
    sa.Column('approved_candidate_hash', sa.CHAR(length=64), nullable=True),
    sa.Column('pre_commit_heads_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('post_commit_heads_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('result_summary_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("commit_kind IN ('normal', 'evolution', 'reversal', 'deletion')", name='ck_evolution_events_commit_kind'),
    sa.CheckConstraint('event_seq > 0', name='ck_evolution_events_event_seq'),
    sa.ForeignKeyConstraint(['approved_by_actor_id'], ['core.actors.actor_id'], name='fk_evolution_events_approved_by_actor_id'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_evolution_events_proposal_id'),
    sa.PrimaryKeyConstraint('evolution_event_id', name=op.f('pk_evolution_events')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_evolution_events_event_seq')),
    schema='evolution'
    )
    op.create_table('impact_analyses',
    sa.Column('impact_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('baseline_seq', sa.BigInteger(), nullable=False),
    sa.Column('direct_targets_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('dependent_objects_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('affected_scopes_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('omitted_objects_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('truncated', sa.Boolean(), nullable=False),
    sa.Column('node_count', sa.Integer(), nullable=False),
    sa.Column('max_depth', sa.Integer(), nullable=False),
    sa.Column('risk_factors_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('analysis_version', sa.Text(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('baseline_seq > 0', name='ck_impact_analyses_baseline_seq'),
    sa.CheckConstraint('event_seq > 0', name='ck_impact_analyses_event_seq'),
    sa.CheckConstraint('max_depth >= 0', name='ck_impact_analyses_max_depth'),
    sa.CheckConstraint('node_count >= 0', name='ck_impact_analyses_node_count'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_impact_analyses_proposal_id'),
    sa.PrimaryKeyConstraint('impact_id', name=op.f('pk_impact_analyses')),
    schema='evolution'
    )
    op.create_table('operations',
    sa.Column('operation_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('ordinal', sa.Integer(), nullable=False),
    sa.Column('operator', sa.Text(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('expected_head_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('operation_payload_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('operation_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('compensation_hint_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("operator IN ('annotate', 'link', 'revise', 'split', 'merge', 'generalize', 'specialize', 'retract', 'quarantine', 'archive', 'delete', 'promote', 'demote', 'reindex', 'recompose')", name='ck_operations_operator'),
    sa.CheckConstraint('event_seq > 0', name='ck_operations_event_seq'),
    sa.CheckConstraint('ordinal >= 0', name='ck_operations_ordinal'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_operations_proposal_id'),
    sa.PrimaryKeyConstraint('operation_id', name=op.f('pk_operations')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_operations_event_seq')),
    schema='evolution'
    )
    op.create_index('uq_operations_proposal_id_operation_hash', 'operations', ['proposal_id', 'operation_hash'], unique=True, schema='evolution')
    op.create_index('uq_operations_proposal_id_ordinal', 'operations', ['proposal_id', 'ordinal'], unique=True, schema='evolution')
    op.create_table('reversals',
    sa.Column('reversal_id', sa.Uuid(), nullable=False),
    sa.Column('original_proposal_id', sa.Uuid(), nullable=False),
    sa.Column('original_event_seq', sa.BigInteger(), nullable=False),
    sa.Column('reversal_proposal_id', sa.Uuid(), nullable=False),
    sa.Column('reason', sa.Text(), nullable=False),
    sa.Column('current_baseline_seq', sa.BigInteger(), nullable=False),
    sa.Column('preserved_events_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('compensation_plan_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('requested_by_actor_id', sa.Uuid(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('current_baseline_seq > 0', name='ck_reversals_current_baseline_seq'),
    sa.CheckConstraint('event_seq > 0', name='ck_reversals_event_seq'),
    sa.CheckConstraint('original_event_seq > 0', name='ck_reversals_original_event_seq'),
    sa.ForeignKeyConstraint(['original_proposal_id'], ['evolution.proposals.proposal_id'], name='fk_reversals_original_proposal_id'),
    sa.ForeignKeyConstraint(['requested_by_actor_id'], ['core.actors.actor_id'], name='fk_reversals_requested_by_actor_id'),
    sa.ForeignKeyConstraint(['reversal_proposal_id'], ['evolution.proposals.proposal_id'], name='fk_reversals_reversal_proposal_id'),
    sa.PrimaryKeyConstraint('reversal_id', name=op.f('pk_reversals')),
    schema='evolution'
    )
    op.create_table('runs',
    sa.Column('run_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('run_type', sa.Text(), nullable=False),
    sa.Column('status', sa.Text(), nullable=False),
    sa.Column('input_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('budget_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('failure_code', sa.Text(), nullable=True),
    sa.Column('failure_detail_json', postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    sa.Column('correlation_id', sa.Uuid(), nullable=True),
    sa.CheckConstraint("run_type IN ('generate', 'counterevidence', 'impact', 'evaluate', 'commit', 'monitor', 'reversal')", name='ck_runs_run_type'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_runs_proposal_id'),
    sa.PrimaryKeyConstraint('run_id', name=op.f('pk_runs')),
    schema='evolution'
    )
    op.create_table('shadow_snapshots',
    sa.Column('shadow_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('manifest_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('shadow_mode', sa.Text(), nullable=False),
    sa.Column('database_key', sa.Text(), nullable=False),
    sa.Column('storage_usage_bytes', sa.BigInteger(), nullable=False),
    sa.Column('build_status', sa.Text(), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('expires_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('destroyed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("shadow_mode IN ('s1_instance', 's2_database', 's3_schema')", name='ck_shadow_snapshots_shadow_mode'),
    sa.CheckConstraint('event_seq > 0', name='ck_shadow_snapshots_event_seq'),
    sa.CheckConstraint('storage_usage_bytes >= 0', name='ck_shadow_snapshots_storage_usage_bytes'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_shadow_snapshots_proposal_id'),
    sa.PrimaryKeyConstraint('shadow_id', name=op.f('pk_shadow_snapshots')),
    schema='evolution'
    )
    op.create_table('evidence_links',
    sa.Column('evidence_link_id', sa.Uuid(), nullable=False),
    sa.Column('link_group_id', sa.Uuid(), nullable=False),
    sa.Column('previous_link_id', sa.Uuid(), nullable=True),
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('segment_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('polarity', sa.Text(), nullable=False),
    sa.Column('directness', sa.Text(), nullable=False),
    sa.Column('evidence_role', sa.Text(), nullable=False),
    sa.Column('assertion_status', sa.Text(), nullable=False),
    sa.Column('source_group_id', sa.Uuid(), nullable=True),
    sa.Column('rationale_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('observed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("assertion_status IN ('active', 'withdrawn', 'quarantined')", name='ck_evidence_links_assertion_status'),
    sa.CheckConstraint("directness IN ('direct', 'indirect', 'self_assessment', 'unresolved')", name='ck_evidence_links_directness'),
    sa.CheckConstraint("evidence_role IN ('observation', 'verification', 'counterexample', 'explanation', 'context')", name='ck_evidence_links_evidence_role'),
    sa.CheckConstraint("polarity IN ('supports', 'refutes', 'contextualizes')", name='ck_evidence_links_polarity'),
    sa.CheckConstraint('event_seq > 0', name='ck_evidence_links_event_seq'),
    sa.ForeignKeyConstraint(['claim_version_id'], ['core.claim_versions.claim_version_id'], name='fk_evidence_links_claim_version_id'),
    sa.ForeignKeyConstraint(['previous_link_id'], ['core.evidence_links.evidence_link_id'], name='fk_evidence_links_previous_link_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_evidence_links_scope_id'),
    sa.ForeignKeyConstraint(['segment_id'], ['core.artifact_segments.segment_id'], name='fk_evidence_links_segment_id'),
    sa.ForeignKeyConstraint(['source_group_id'], ['core.source_groups.source_group_id'], name='fk_evidence_links_source_group_id'),
    sa.PrimaryKeyConstraint('evidence_link_id', name=op.f('pk_evidence_links')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_evidence_links_event_seq')),
    sa.UniqueConstraint('previous_link_id', name=op.f('uq_evidence_links_previous_link_id')),
    schema='core'
    )
    op.create_index('ix_evidence_links_claim_version_id_assertion_status', 'evidence_links', ['claim_version_id', 'assertion_status'], unique=False, schema='core')
    op.create_index('ix_evidence_links_link_group_id_event_seq', 'evidence_links', ['link_group_id', 'event_seq'], unique=False, schema='core')
    op.create_index('ix_evidence_links_segment_id', 'evidence_links', ['segment_id'], unique=False, schema='core')
    op.create_index('ix_evidence_links_source_group_id', 'evidence_links', ['source_group_id'], unique=False, schema='core')
    op.create_table('pattern_supports',
    sa.Column('pattern_support_id', sa.Uuid(), nullable=False),
    sa.Column('pattern_version_id', sa.Uuid(), nullable=False),
    sa.Column('support_type', sa.Text(), nullable=False),
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('episode_id', sa.Uuid(), nullable=False),
    sa.Column('source_group_id', sa.Uuid(), nullable=True),
    sa.Column('support_role', sa.Text(), nullable=False),
    sa.Column('counterexample_status', sa.Text(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('event_seq > 0', name='ck_pattern_supports_event_seq'),
    sa.ForeignKeyConstraint(['claim_version_id'], ['core.claim_versions.claim_version_id'], name='fk_pattern_supports_claim_version_id'),
    sa.ForeignKeyConstraint(['episode_id'], ['core.episodes.episode_id'], name='fk_pattern_supports_episode_id'),
    sa.ForeignKeyConstraint(['pattern_version_id'], ['core.pattern_versions.pattern_version_id'], name='fk_pattern_supports_pattern_version_id'),
    sa.ForeignKeyConstraint(['source_group_id'], ['core.source_groups.source_group_id'], name='fk_pattern_supports_source_group_id'),
    sa.PrimaryKeyConstraint('pattern_support_id', name=op.f('pk_pattern_supports')),
    schema='core'
    )
    op.create_table('verification_plans',
    sa.Column('plan_id', sa.Uuid(), nullable=False),
    sa.Column('judgment_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('metric_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('window_range', postgresql.TSTZRANGE(), nullable=False),
    sa.Column('source_policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('counterevidence_policy_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('adapter_key', sa.Text(), nullable=False),
    sa.Column('plan_status', sa.Text(), nullable=False),
    sa.Column('dedupe_key', sa.Text(), nullable=False),
    sa.Column('is_retrospective', sa.Boolean(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("plan_status IN ('scheduled', 'due', 'settling', 'settled', 'expired', 'cancelled')", name='ck_verification_plans_plan_status'),
    sa.CheckConstraint('NOT isempty(window_range)', name='ck_verification_plans_window_range'),
    sa.CheckConstraint('event_seq > 0', name='ck_verification_plans_event_seq'),
    sa.ForeignKeyConstraint(['judgment_id'], ['core.judgment_snapshots.judgment_id'], name='fk_verification_plans_judgment_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_verification_plans_scope_id'),
    sa.PrimaryKeyConstraint('plan_id', name=op.f('pk_verification_plans')),
    sa.UniqueConstraint('dedupe_key', name=op.f('uq_verification_plans_dedupe_key')),
    schema='core'
    )
    op.create_table('evaluations',
    sa.Column('evaluation_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('shadow_id', sa.Uuid(), nullable=True),
    sa.Column('baseline_seq', sa.BigInteger(), nullable=False),
    sa.Column('knowledge_seq', sa.BigInteger(), nullable=False),
    sa.Column('world_as_of', sa.DateTime(timezone=True), nullable=True),
    sa.Column('dataset_run_id', sa.Uuid(), nullable=True),
    sa.Column('utility_gate_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('trust_gate_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('invariant_gate_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('overall_decision', sa.Text(), nullable=False),
    sa.Column('candidate_hash', sa.CHAR(length=64), nullable=False),
    sa.Column('algorithm_versions_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('started_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('completed_at', sa.DateTime(timezone=True), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint('baseline_seq > 0', name='ck_evaluations_baseline_seq'),
    sa.CheckConstraint('event_seq > 0', name='ck_evaluations_event_seq'),
    sa.CheckConstraint('knowledge_seq > 0', name='ck_evaluations_knowledge_seq'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_evaluations_proposal_id'),
    sa.ForeignKeyConstraint(['shadow_id'], ['evolution.shadow_snapshots.shadow_id'], name='fk_evaluations_shadow_id'),
    sa.PrimaryKeyConstraint('evaluation_id', name=op.f('pk_evaluations')),
    schema='evolution'
    )
    op.create_table('outcome_events',
    sa.Column('outcome_id', sa.Uuid(), nullable=False),
    sa.Column('plan_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('outcome_status', sa.Text(), nullable=False),
    sa.Column('outcome_value_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('result_segment_id', sa.Uuid(), nullable=True),
    sa.Column('observed_at', sa.DateTime(timezone=True), nullable=False),
    sa.Column('corrects_outcome_id', sa.Uuid(), nullable=True),
    sa.Column('adapter_key', sa.Text(), nullable=False),
    sa.Column('external_event_key', sa.Text(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("outcome_status IN ('hit', 'miss', 'partial', 'inconclusive', 'unverifiable')", name='ck_outcome_events_outcome_status'),
    sa.CheckConstraint('event_seq > 0', name='ck_outcome_events_event_seq'),
    sa.ForeignKeyConstraint(['corrects_outcome_id'], ['core.outcome_events.outcome_id'], name='fk_outcome_events_corrects_outcome_id'),
    sa.ForeignKeyConstraint(['plan_id'], ['core.verification_plans.plan_id'], name='fk_outcome_events_plan_id'),
    sa.ForeignKeyConstraint(['result_segment_id'], ['core.artifact_segments.segment_id'], name='fk_outcome_events_result_segment_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_outcome_events_scope_id'),
    sa.PrimaryKeyConstraint('outcome_id', name=op.f('pk_outcome_events')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_outcome_events_event_seq')),
    schema='core'
    )
    op.create_index('uq_outcome_events_plan_id_adapter_key_external_event_key', 'outcome_events', ['plan_id', 'adapter_key', 'external_event_key'], unique=True, schema='core')
    op.create_table('evaluation_metrics',
    sa.Column('metric_id', sa.Uuid(), nullable=False),
    sa.Column('evaluation_id', sa.Uuid(), nullable=False),
    sa.Column('panel', sa.Text(), nullable=False),
    sa.Column('metric_name', sa.Text(), nullable=False),
    sa.Column('baseline_value', sa.Numeric(), nullable=True),
    sa.Column('candidate_value', sa.Numeric(), nullable=True),
    sa.Column('delta_value', sa.Numeric(), nullable=True),
    sa.Column('sample_size', sa.Integer(), nullable=False),
    sa.Column('variance_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('gate_result', sa.Text(), nullable=False),
    sa.Column('details_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.CheckConstraint("panel IN ('utility', 'trust', 'invariant')", name='ck_evaluation_metrics_panel'),
    sa.CheckConstraint('sample_size >= 0', name='ck_evaluation_metrics_sample_size'),
    sa.ForeignKeyConstraint(['evaluation_id'], ['evolution.evaluations.evaluation_id'], name='fk_evaluation_metrics_evaluation_id'),
    sa.PrimaryKeyConstraint('metric_id', name=op.f('pk_evaluation_metrics')),
    schema='evolution'
    )
    op.create_table('evidence_set_deltas',
    sa.Column('delta_id', sa.Uuid(), nullable=False),
    sa.Column('proposal_id', sa.Uuid(), nullable=False),
    sa.Column('operation_id', sa.Uuid(), nullable=False),
    sa.Column('change_type', sa.Text(), nullable=False),
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('evidence_link_id', sa.Uuid(), nullable=False),
    sa.Column('source_group_id', sa.Uuid(), nullable=True),
    sa.Column('reason', sa.Text(), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("change_type IN ('add', 'retain', 'remove', 'reclassify')", name='ck_evidence_set_deltas_change_type'),
    sa.CheckConstraint('event_seq > 0', name='ck_evidence_set_deltas_event_seq'),
    sa.ForeignKeyConstraint(['claim_version_id'], ['core.claim_versions.claim_version_id'], name='fk_evidence_set_deltas_claim_version_id'),
    sa.ForeignKeyConstraint(['evidence_link_id'], ['core.evidence_links.evidence_link_id'], name='fk_evidence_set_deltas_evidence_link_id'),
    sa.ForeignKeyConstraint(['operation_id'], ['evolution.operations.operation_id'], name='fk_evidence_set_deltas_operation_id'),
    sa.ForeignKeyConstraint(['proposal_id'], ['evolution.proposals.proposal_id'], name='fk_evidence_set_deltas_proposal_id'),
    sa.ForeignKeyConstraint(['source_group_id'], ['core.source_groups.source_group_id'], name='fk_evidence_set_deltas_source_group_id'),
    sa.PrimaryKeyConstraint('delta_id', name=op.f('pk_evidence_set_deltas')),
    schema='evolution'
    )
    op.create_table('attribution_records',
    sa.Column('attribution_id', sa.Uuid(), nullable=False),
    sa.Column('outcome_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('target_type', sa.Text(), nullable=False),
    sa.Column('target_id', sa.Uuid(), nullable=False),
    sa.Column('directness', sa.Text(), nullable=False),
    sa.Column('attribution_effect', sa.Text(), nullable=False),
    sa.Column('independent_source_groups', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('dependency_path_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('method_version', sa.Text(), nullable=False),
    sa.Column('rationale_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("attribution_effect IN ('supports', 'refutes', 'inconclusive', 'needs_review')", name='ck_attribution_records_attribution_effect'),
    sa.CheckConstraint("directness IN ('direct', 'indirect', 'self_assessment', 'unresolved')", name='ck_attribution_records_directness'),
    sa.CheckConstraint("target_type IN ('judgment', 'claim_version', 'dependency', 'procedure')", name='ck_attribution_records_target_type'),
    sa.CheckConstraint('event_seq > 0', name='ck_attribution_records_event_seq'),
    sa.ForeignKeyConstraint(['outcome_id'], ['core.outcome_events.outcome_id'], name='fk_attribution_records_outcome_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_attribution_records_scope_id'),
    sa.PrimaryKeyConstraint('attribution_id', name=op.f('pk_attribution_records')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_attribution_records_event_seq')),
    schema='core'
    )
    op.create_table('belief_revisions',
    sa.Column('belief_revision_id', sa.Uuid(), nullable=False),
    sa.Column('claim_id', sa.Uuid(), nullable=False),
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('scope_id', sa.Uuid(), nullable=False),
    sa.Column('previous_revision_id', sa.Uuid(), nullable=True),
    sa.Column('epistemic_status', sa.Text(), nullable=False),
    sa.Column('verification_status', sa.Text(), nullable=False),
    sa.Column('availability_status', sa.Text(), nullable=False),
    sa.Column('confidence', sa.Numeric(precision=6, scale=5), nullable=True),
    sa.Column('calibration_context_id', sa.Uuid(), nullable=True),
    sa.Column('reason_code', sa.Text(), nullable=False),
    sa.Column('rationale_json', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('attribution_record_id', sa.Uuid(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("availability_status IN ('active', 'needs_review', 'quarantined', 'archived', 'deleting')", name='ck_belief_revisions_availability_status'),
    sa.CheckConstraint("epistemic_status IN ('unknown', 'supported', 'refuted', 'contested', 'unverifiable')", name='ck_belief_revisions_epistemic_status'),
    sa.CheckConstraint("verification_status IN ('unverified', 'partially_verified', 'verified', 'stale')", name='ck_belief_revisions_verification_status'),
    sa.CheckConstraint('confidence IS NULL OR (confidence >= 0 AND confidence <= 1)', name='ck_belief_revisions_confidence'),
    sa.CheckConstraint('confidence IS NULL OR calibration_context_id IS NOT NULL', name='ck_belief_revisions_calibration_context_id'),
    sa.CheckConstraint('event_seq > 0', name='ck_belief_revisions_event_seq'),
    sa.ForeignKeyConstraint(['attribution_record_id'], ['core.attribution_records.attribution_id'], name='fk_belief_revisions_attribution_record_id'),
    sa.ForeignKeyConstraint(['claim_id'], ['core.claims.claim_id'], name='fk_belief_revisions_claim_id'),
    sa.ForeignKeyConstraint(['claim_version_id'], ['core.claim_versions.claim_version_id'], name='fk_belief_revisions_claim_version_id'),
    sa.ForeignKeyConstraint(['previous_revision_id'], ['core.belief_revisions.belief_revision_id'], name='fk_belief_revisions_previous_revision_id'),
    sa.ForeignKeyConstraint(['scope_id'], ['core.scopes.scope_id'], name='fk_belief_revisions_scope_id'),
    sa.PrimaryKeyConstraint('belief_revision_id', name=op.f('pk_belief_revisions')),
    sa.UniqueConstraint('event_seq', name=op.f('uq_belief_revisions_event_seq')),
    sa.UniqueConstraint('previous_revision_id', name=op.f('uq_belief_revisions_previous_revision_id')),
    schema='core'
    )
    op.create_index('ix_belief_revisions_scope_id_claim_id_event_seq_desc', 'belief_revisions', ['scope_id', 'claim_id', sa.literal_column('event_seq DESC')], unique=False, schema='core')
    op.create_index('uq_belief_revisions_scope_id_claim_id_event_seq', 'belief_revisions', ['scope_id', 'claim_id', 'event_seq'], unique=True, schema='core')
    op.create_table('judgment_basis',
    sa.Column('judgment_basis_id', sa.Uuid(), nullable=False),
    sa.Column('judgment_id', sa.Uuid(), nullable=False),
    sa.Column('claim_version_id', sa.Uuid(), nullable=False),
    sa.Column('belief_revision_id', sa.Uuid(), nullable=True),
    sa.Column('evidence_link_id', sa.Uuid(), nullable=True),
    sa.Column('basis_role', sa.Text(), nullable=False),
    sa.Column('context_item_id', sa.Uuid(), nullable=True),
    sa.Column('event_seq', sa.BigInteger(), nullable=False),
    sa.Column('recorded_at', sa.DateTime(timezone=True), nullable=False),
    sa.CheckConstraint("basis_role IN ('support', 'counterevidence', 'constraint', 'background', 'procedure')", name='ck_judgment_basis_basis_role'),
    sa.CheckConstraint('event_seq > 0', name='ck_judgment_basis_event_seq'),
    sa.ForeignKeyConstraint(['belief_revision_id'], ['core.belief_revisions.belief_revision_id'], name='fk_judgment_basis_belief_revision_id'),
    sa.ForeignKeyConstraint(['claim_version_id'], ['core.claim_versions.claim_version_id'], name='fk_judgment_basis_claim_version_id'),
    sa.ForeignKeyConstraint(['evidence_link_id'], ['core.evidence_links.evidence_link_id'], name='fk_judgment_basis_evidence_link_id'),
    sa.ForeignKeyConstraint(['judgment_id'], ['core.judgment_snapshots.judgment_id'], name='fk_judgment_basis_judgment_id'),
    sa.PrimaryKeyConstraint('judgment_basis_id', name=op.f('pk_judgment_basis')),
    schema='core'
    )
    # ### end Alembic commands ###


def downgrade() -> None:
    # ### commands auto generated by Alembic - please adjust! ###
    op.drop_table('judgment_basis', schema='core')
    op.drop_index('uq_belief_revisions_scope_id_claim_id_event_seq', table_name='belief_revisions', schema='core')
    op.drop_index('ix_belief_revisions_scope_id_claim_id_event_seq_desc', table_name='belief_revisions', schema='core')
    op.drop_table('belief_revisions', schema='core')
    op.drop_table('attribution_records', schema='core')
    op.drop_table('evidence_set_deltas', schema='evolution')
    op.drop_table('evaluation_metrics', schema='evolution')
    op.drop_index('uq_outcome_events_plan_id_adapter_key_external_event_key', table_name='outcome_events', schema='core')
    op.drop_table('outcome_events', schema='core')
    op.drop_table('evaluations', schema='evolution')
    op.drop_table('verification_plans', schema='core')
    op.drop_table('pattern_supports', schema='core')
    op.drop_index('ix_evidence_links_source_group_id', table_name='evidence_links', schema='core')
    op.drop_index('ix_evidence_links_segment_id', table_name='evidence_links', schema='core')
    op.drop_index('ix_evidence_links_link_group_id_event_seq', table_name='evidence_links', schema='core')
    op.drop_index('ix_evidence_links_claim_version_id_assertion_status', table_name='evidence_links', schema='core')
    op.drop_table('evidence_links', schema='core')
    op.drop_table('shadow_snapshots', schema='evolution')
    op.drop_table('runs', schema='evolution')
    op.drop_table('reversals', schema='evolution')
    op.drop_index('uq_operations_proposal_id_ordinal', table_name='operations', schema='evolution')
    op.drop_index('uq_operations_proposal_id_operation_hash', table_name='operations', schema='evolution')
    op.drop_table('operations', schema='evolution')
    op.drop_table('impact_analyses', schema='evolution')
    op.drop_table('evolution_events', schema='evolution')
    op.drop_table('approvals', schema='evolution')
    op.drop_index('uq_procedure_versions_procedure_id_version_no', table_name='procedure_versions', schema='core')
    op.drop_table('procedure_versions', schema='core')
    op.drop_index('uq_pattern_versions_pattern_id_version_no', table_name='pattern_versions', schema='core')
    op.drop_table('pattern_versions', schema='core')
    op.drop_index('ix_observations_source_segment_id', table_name='observations', schema='core')
    op.drop_index('ix_observations_scope_id_subject_key_observed_at', table_name='observations', schema='core')
    op.drop_table('observations', schema='core')
    op.drop_table('judgment_snapshots', schema='core')
    op.drop_index('uq_claim_versions_claim_id_version_no', table_name='claim_versions', schema='core')
    op.drop_index('ix_claim_versions_valid_range', table_name='claim_versions', schema='core', postgresql_using='gist')
    op.drop_index('ix_claim_versions_content_hash', table_name='claim_versions', schema='core')
    op.drop_index('ix_claim_versions_claim_id_version_no_desc', table_name='claim_versions', schema='core')
    op.drop_table('claim_versions', schema='core')
    op.drop_index('ix_proposals_scope_id_status_risk_level', table_name='proposals', schema='evolution')
    op.drop_index('ix_proposals_dedupe_key', table_name='proposals', schema='evolution')
    op.drop_index('ix_proposals_baseline_seq', table_name='proposals', schema='evolution')
    op.drop_table('proposals', schema='evolution')
    op.drop_table('metrics', schema='evaluation')
    op.drop_index('uq_experiment_results_experiment_run_id_task_item_id', table_name='experiment_results', schema='evaluation')
    op.drop_table('experiment_results', schema='evaluation')
    op.drop_index('ix_transformation_lineage_output_type_output_id', table_name='transformation_lineage', schema='core')
    op.drop_index('ix_transformation_lineage_input_type_input_id', table_name='transformation_lineage', schema='core')
    op.drop_table('transformation_lineage', schema='core')
    op.drop_index('uq_source_revisions_source_id_revision_no', table_name='source_revisions', schema='core')
    op.drop_index('uq_source_revisions_source_id_artifact_id', table_name='source_revisions', schema='core')
    op.drop_table('source_revisions', schema='core')
    op.drop_table('source_group_members', schema='core')
    op.drop_table('source_assertions', schema='core')
    op.drop_table('procedures', schema='core')
    op.drop_table('pin_assertions', schema='core')
    op.drop_table('patterns', schema='core')
    op.drop_table('episodes', schema='core')
    op.drop_index('ix_domain_events_scope_id_event_seq', table_name='domain_events', schema='core')
    op.drop_index('ix_domain_events_recorded_at_event_seq', table_name='domain_events', schema='core')
    op.drop_index('ix_domain_events_event_type_event_seq', table_name='domain_events', schema='core')
    op.drop_index('ix_domain_events_correlation_id', table_name='domain_events', schema='core')
    op.drop_index('ix_domain_events_aggregate_type_aggregate_id_event_seq', table_name='domain_events', schema='core')
    op.drop_table('domain_events', schema='core')
    op.drop_index('uq_claims_claim_id_scope_id', table_name='claims', schema='core')
    op.drop_index('ix_claims_scope_id_subject_key_claim_type', table_name='claims', schema='core')
    op.drop_table('claims', schema='core')
    op.drop_index('uq_artifact_segments_artifact_id_seg_ordinal_sha256', table_name='artifact_segments', schema='core')
    op.drop_table('artifact_segments', schema='core')
    op.drop_index('ix_package_item_refs_target_type_target_id', table_name='package_item_refs', schema='projection')
    op.drop_index('ix_package_item_refs_context_package_id', table_name='package_item_refs', schema='projection')
    op.drop_table('package_item_refs', schema='projection')
    op.drop_table('retention_runs', schema='ops')
    op.drop_index('uq_job_attempts_job_id_fence_token', table_name='job_attempts', schema='ops')
    op.drop_index('uq_job_attempts_job_id_attempt_no', table_name='job_attempts', schema='ops')
    op.drop_table('job_attempts', schema='ops')
    op.drop_table('deletion_items', schema='ops')
    op.drop_table('stability_policies', schema='evolution')
    op.drop_table('task_items', schema='evaluation')
    op.drop_table('experiment_runs', schema='evaluation')
    op.drop_index('ix_sources_scope_id_locator_fingerprint', table_name='sources', schema='core')
    op.drop_table('sources', schema='core')
    op.drop_table('source_groups', schema='core')
    op.drop_index('uq_artifacts_artifact_id_scope_id', table_name='artifacts', schema='core')
    op.drop_index('ix_artifacts_scope_id_sha256', table_name='artifacts', schema='core')
    op.drop_table('artifacts', schema='core')
    op.drop_index('uq_actors_scope_id_actor_type_external_key', table_name='actors', schema='core')
    op.drop_table('actors', schema='core')
    op.drop_index('ix_summaries_projection_version_target_type_target_id', table_name='summaries', schema='projection')
    op.drop_table('summaries', schema='projection')
    op.drop_index('ix_search_documents_pv_scope_avail', table_name='search_documents', schema='projection')
    op.drop_index('ix_search_documents_projection_version_target_type_target_id', table_name='search_documents', schema='projection')
    op.drop_index('ix_search_documents_lexical_vector', table_name='search_documents', schema='projection', postgresql_using='gin')
    op.drop_table('search_documents', schema='projection')
    op.drop_table('retrieval_traces', schema='projection')
    op.drop_table('graph_edges', schema='projection')
    op.drop_index('ix_embeddings_projection_version_target_type_target_id', table_name='embeddings', schema='projection')
    op.drop_table('embeddings', schema='projection')
    op.drop_table('current_beliefs', schema='projection')
    op.drop_table('context_packages', schema='projection')
    op.drop_table('retention_policies', schema='ops')
    op.drop_table('projection_checkpoints', schema='ops')
    op.drop_table('maintenance_locks', schema='ops')
    op.drop_table('ledger_checkpoints', schema='ops')
    op.drop_index('uq_jobs_dedupe_key_active', table_name='jobs', schema='ops', postgresql_where=sa.text("status IN ('queued', 'leased', 'running', 'retry_wait')"))
    op.drop_index('ix_jobs_status_available_at_priority_created_at', table_name='jobs', schema='ops')
    op.drop_index('ix_jobs_lease_expires_at', table_name='jobs', schema='ops')
    op.drop_index('ix_jobs_job_type_status', table_name='jobs', schema='ops')
    op.drop_table('jobs', schema='ops')
    op.drop_table('idempotency_records', schema='ops')
    op.drop_table('deletion_requests', schema='ops')
    op.drop_index('uq_task_sets_name_version', table_name='task_sets', schema='evaluation')
    op.drop_table('task_sets', schema='evaluation')
    op.drop_table('tombstones', schema='core')
    op.drop_index('ix_scopes_parent_scope_id_scope_id', table_name='scopes', schema='core')
    op.drop_table('scopes', schema='core')
    # --- Teardown: cleanly drop ledger sequence and schemas (idempotent) ---
    op.execute("DROP SEQUENCE IF EXISTS ops.ledger_event_seq")
    for schema in reversed(SCHEMAS):
        op.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
