"""Phase 3.4: PostgreSQL background_jobs, background_job_attempts, and source_embeddings tables.

Revision ID: 0004_phase34_hybrid_workers
Revises: 0003_security_persistence
Create Date: 2026-12-21 12:20:00+00:00
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0004_phase34_hybrid_workers"
down_revision: Union[str, Sequence[str], None] = "0003_security_persistence"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "background_jobs",
        sa.Column("job_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("job_type", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("stage", sa.String(length=48), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True),
        sa.Column("created_by_user_id", sa.String(length=64), nullable=True),
        sa.Column("created_by_type", sa.String(length=32), nullable=False),
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
        sa.Column("payload_json", sa.Text(), nullable=False),
        sa.Column("result_json", sa.Text(), nullable=True),
        sa.Column("error_summary", sa.Text(), nullable=True),
        sa.Column("progress_current", sa.Integer(), nullable=False),
        sa.Column("progress_total", sa.Integer(), nullable=False),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False),
        sa.Column("next_run_at", sa.Float(), nullable=False),
        sa.Column("worker_id", sa.String(length=64), nullable=True),
        sa.Column("lease_expires_at", sa.Float(), nullable=True),
        sa.Column("started_at", sa.String(length=40), nullable=True),
        sa.Column("completed_at", sa.String(length=40), nullable=True),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_background_jobs_workspace",
        ),
        sa.PrimaryKeyConstraint("job_id"),
        sa.UniqueConstraint(
            "org_id",
            "workspace_id",
            "job_type",
            "idempotency_key",
            name="uq_background_jobs_idempotency",
        ),
    )
    op.create_index("ix_bg_jobs_claim", "background_jobs", ["status", "next_run_at"], unique=False)
    op.create_index("ix_bg_jobs_tenant_created", "background_jobs", ["org_id", "workspace_id", "created_at"], unique=False)

    op.create_table(
        "background_job_attempts",
        sa.Column("attempt_id", sa.String(length=64), nullable=False),
        sa.Column("job_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column("worker_id", sa.String(length=64), nullable=False),
        sa.Column("outcome", sa.String(length=32), nullable=False),
        sa.Column("stage", sa.String(length=48), nullable=False),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("started_at", sa.String(length=40), nullable=False),
        sa.Column("finished_at", sa.String(length=40), nullable=True),
        sa.ForeignKeyConstraint(["job_id"], ["background_jobs.job_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("attempt_id"),
    )
    op.create_index("ix_bg_job_attempts_job", "background_job_attempts", ["job_id", "attempt_number"], unique=False)

    op.create_table(
        "source_embeddings",
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("source_id", sa.String(length=128), nullable=False),
        sa.Column("embedding_model", sa.String(length=128), nullable=False),
        sa.Column("dimensions", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=128), nullable=False),
        sa.Column("vector_json", sa.Text(), nullable=False),
        sa.Column("valid_from", sa.String(length=40), nullable=True),
        sa.Column("valid_to", sa.String(length=40), nullable=True),
        sa.Column("tx_from", sa.String(length=40), nullable=False),
        sa.Column("tx_to", sa.String(length=40), nullable=True),
        sa.Column("is_current", sa.Integer(), nullable=False),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_source_embeddings_workspace",
        ),
        sa.PrimaryKeyConstraint("org_id", "workspace_id", "source_id"),
    )
    op.create_index(
        "ix_source_embeddings_tenant_tx",
        "source_embeddings",
        ["org_id", "workspace_id", "is_current", "tx_from"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_source_embeddings_tenant_tx", table_name="source_embeddings")
    op.drop_table("source_embeddings")
    op.drop_index("ix_bg_job_attempts_job", table_name="background_job_attempts")
    op.drop_table("background_job_attempts")
    op.drop_index("ix_bg_jobs_tenant_created", table_name="background_jobs")
    op.drop_index("ix_bg_jobs_claim", table_name="background_jobs")
    op.drop_table("background_jobs")
