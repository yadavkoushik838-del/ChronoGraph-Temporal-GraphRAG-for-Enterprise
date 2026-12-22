"""Phase 3.5: AI gateway usage metering, quotas, evaluation runs, and investigation workspace tables.

Revision ID: 0005_phase35_gateway_evals_investigations
Revises: 0004_phase34_hybrid_workers
Create Date: 2026-12-22 10:05:00+00:00
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0005_phase35_gateway_evals_investigations"
down_revision: Union[str, Sequence[str], None] = "0004_phase34_hybrid_workers"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "ai_usage_events",
        sa.Column("event_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("user_id", sa.String(length=64), nullable=True),
        sa.Column("operation", sa.String(length=32), nullable=False),
        sa.Column("provider", sa.String(length=48), nullable=False),
        sa.Column("model", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("fallback_used", sa.Integer(), nullable=False),
        sa.Column("prompt_tokens", sa.Integer(), nullable=False),
        sa.Column("completion_tokens", sa.Integer(), nullable=False),
        sa.Column("total_tokens", sa.Integer(), nullable=False),
        sa.Column("latency_ms", sa.Float(), nullable=False),
        sa.Column("estimated_cost_usd", sa.Float(), nullable=False),
        sa.Column("error_type", sa.String(length=64), nullable=True),
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.Column("usage_day", sa.String(length=10), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_ai_usage_events_workspace",
        ),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index("ix_ai_usage_tenant_day", "ai_usage_events", ["org_id", "workspace_id", "usage_day"], unique=False)
    op.create_index("ix_ai_usage_tenant_created", "ai_usage_events", ["org_id", "workspace_id", "created_at"], unique=False)

    op.create_table(
        "workspace_ai_quotas",
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("daily_request_limit", sa.Integer(), nullable=False),
        sa.Column("daily_token_limit", sa.Integer(), nullable=False),
        sa.Column("monthly_token_limit", sa.Integer(), nullable=False),
        sa.Column("allowed_providers_json", sa.Text(), nullable=False),
        sa.Column("default_provider", sa.String(length=48), nullable=False),
        sa.Column("default_model", sa.String(length=128), nullable=True),
        sa.Column("enforce_hard_limit", sa.Integer(), nullable=False),
        sa.Column("updated_by_user_id", sa.String(length=64), nullable=True),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_workspace_ai_quotas_workspace",
        ),
        sa.PrimaryKeyConstraint("org_id", "workspace_id"),
    )

    op.create_table(
        "investigations",
        sa.Column("investigation_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("title", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("question", sa.Text(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("severity", sa.String(length=24), nullable=False),
        sa.Column("owner_user_id", sa.String(length=64), nullable=True),
        sa.Column("assigned_to_user_id", sa.String(length=64), nullable=True),
        sa.Column("session_id", sa.String(length=64), nullable=True),
        sa.Column("as_of", sa.String(length=40), nullable=True),
        sa.Column("valid_at", sa.String(length=40), nullable=True),
        sa.Column("tx_as_of", sa.String(length=40), nullable=True),
        sa.Column("answer_snapshot", sa.Text(), nullable=False),
        sa.Column("synthesis_mode", sa.String(length=48), nullable=False),
        sa.Column("tags_json", sa.Text(), nullable=False),
        sa.Column("citations_json", sa.Text(), nullable=False),
        sa.Column("evidence_json", sa.Text(), nullable=False),
        sa.Column("subgraph_json", sa.Text(), nullable=False),
        sa.Column("conflicts_json", sa.Text(), nullable=False),
        sa.Column("timeline_events_json", sa.Text(), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_investigations_workspace",
        ),
        sa.PrimaryKeyConstraint("investigation_id"),
    )
    op.create_index("ix_investigations_tenant_updated", "investigations", ["org_id", "workspace_id", "updated_at"], unique=False)

    op.create_table(
        "investigation_notes",
        sa.Column("note_id", sa.String(length=64), nullable=False),
        sa.Column("investigation_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("author_user_id", sa.String(length=64), nullable=True),
        sa.Column("author_type", sa.String(length=32), nullable=False),
        sa.Column("note_type", sa.String(length=32), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("cited_source_ids_json", sa.Text(), nullable=False),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(["investigation_id"], ["investigations.investigation_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("note_id"),
    )
    op.create_index("ix_investigation_notes_inv_created", "investigation_notes", ["investigation_id", "created_at"], unique=False)

    op.create_table(
        "evaluation_runs",
        sa.Column("eval_run_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("dataset_name", sa.String(length=128), nullable=False),
        sa.Column("dataset_version", sa.String(length=32), nullable=False),
        sa.Column("retrieval_mode", sa.String(length=32), nullable=False),
        sa.Column("synthesis_mode", sa.String(length=32), nullable=False),
        sa.Column("provider", sa.String(length=48), nullable=True),
        sa.Column("model", sa.String(length=128), nullable=True),
        sa.Column("case_count", sa.Integer(), nullable=False),
        sa.Column("passed_count", sa.Integer(), nullable=False),
        sa.Column("metrics_json", sa.Text(), nullable=False),
        sa.Column("results_json", sa.Text(), nullable=False),
        sa.Column("triggered_by_user_id", sa.String(length=64), nullable=True),
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
        sa.Column("duration_ms", sa.Float(), nullable=False),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_evaluation_runs_workspace",
        ),
        sa.PrimaryKeyConstraint("eval_run_id"),
    )
    op.create_index("ix_evaluation_runs_tenant_created", "evaluation_runs", ["org_id", "workspace_id", "created_at"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_evaluation_runs_tenant_created", table_name="evaluation_runs")
    op.drop_table("evaluation_runs")
    op.drop_index("ix_investigation_notes_inv_created", table_name="investigation_notes")
    op.drop_table("investigation_notes")
    op.drop_index("ix_investigations_tenant_updated", table_name="investigations")
    op.drop_table("investigations")
    op.drop_table("workspace_ai_quotas")
    op.drop_index("ix_ai_usage_tenant_created", table_name="ai_usage_events")
    op.drop_index("ix_ai_usage_tenant_day", table_name="ai_usage_events")
    op.drop_table("ai_usage_events")
