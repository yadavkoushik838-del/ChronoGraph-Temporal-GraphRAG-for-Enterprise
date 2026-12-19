"""Tenant-partitioned control-plane state tables (conversations, watermarks, settings, audit).

Revision ID: 0002_tenant_persistence
Revises: 0001_identity_rbac
Create Date: 2026-12-18 23:10:00+00:00
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0002_tenant_persistence"
down_revision: Union[str, Sequence[str], None] = "0001_identity_rbac"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "conversations",
        sa.Column("session_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("created_by_user_id", sa.String(length=64), nullable=True),
        sa.Column("visibility", sa.String(length=32), nullable=False),
        sa.Column("title", sa.String(length=256), nullable=False),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_conversations_workspace",
        ),
        sa.PrimaryKeyConstraint("session_id"),
    )
    op.create_index(
        "ix_conversations_org_ws_updated",
        "conversations",
        ["org_id", "workspace_id", "updated_at"],
        unique=False,
    )

    op.create_table(
        "conversation_messages",
        sa.Column("message_id", sa.String(length=64), nullable=False),
        sa.Column("session_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("seq_index", sa.Integer(), nullable=False),
        sa.Column("role", sa.String(length=32), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column("timestamp", sa.String(length=40), nullable=False),
        sa.Column("metadata_json", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(
            ["session_id"],
            ["conversations.session_id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("message_id"),
    )
    op.create_index(
        "ix_conv_messages_session_seq",
        "conversation_messages",
        ["session_id", "seq_index"],
        unique=False,
    )
    op.create_index(
        "ix_conv_messages_tenant",
        "conversation_messages",
        ["org_id", "workspace_id"],
        unique=False,
    )

    op.create_table(
        "connector_watermarks",
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("cursor", sa.String(length=128), nullable=True),
        sa.Column("target_cursors_json", sa.Text(), nullable=False),
        sa.Column("last_sync_at", sa.String(length=40), nullable=True),
        sa.Column("last_attempt_at", sa.String(length=40), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("last_records_valid", sa.Integer(), nullable=False),
        sa.Column("last_records_updated", sa.Integer(), nullable=False),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_connector_watermarks_workspace",
        ),
        sa.PrimaryKeyConstraint("org_id", "workspace_id", "provider"),
    )

    op.create_table(
        "workspace_settings",
        sa.Column("org_id", sa.String(length=64), nullable=False),
        sa.Column("workspace_id", sa.String(length=64), nullable=False),
        sa.Column("ollama_model", sa.String(length=128), nullable=True),
        sa.Column("extraction_mode", sa.String(length=32), nullable=True),
        sa.Column("synthesis_mode", sa.String(length=32), nullable=True),
        sa.Column("updated_by_user_id", sa.String(length=64), nullable=True),
        sa.Column("updated_at", sa.String(length=40), nullable=False),
        sa.ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_workspace_settings_workspace",
        ),
        sa.PrimaryKeyConstraint("org_id", "workspace_id"),
    )

    op.create_table(
        "audit_events",
        sa.Column("audit_id", sa.String(length=64), nullable=False),
        sa.Column("org_id", sa.String(length=64), nullable=True),
        sa.Column("workspace_id", sa.String(length=64), nullable=True),
        sa.Column("actor_principal_id", sa.String(length=128), nullable=False),
        sa.Column("actor_type", sa.String(length=32), nullable=False),
        sa.Column("action", sa.String(length=128), nullable=False),
        sa.Column("resource_type", sa.String(length=64), nullable=False),
        sa.Column("resource_id", sa.String(length=128), nullable=False),
        sa.Column("outcome", sa.String(length=32), nullable=False),
        sa.Column("correlation_id", sa.String(length=64), nullable=True),
        sa.Column("metadata_json", sa.Text(), nullable=False),
        sa.Column("created_at", sa.String(length=40), nullable=False),
        sa.PrimaryKeyConstraint("audit_id"),
    )
    op.create_index(
        "ix_audit_events_tenant_created",
        "audit_events",
        ["org_id", "workspace_id", "created_at"],
        unique=False,
    )
    op.create_index("ix_audit_events_corr", "audit_events", ["correlation_id"], unique=False)


def downgrade() -> None:
    op.drop_index("ix_audit_events_corr", table_name="audit_events")
    op.drop_index("ix_audit_events_tenant_created", table_name="audit_events")
    op.drop_table("audit_events")
    op.drop_table("workspace_settings")
    op.drop_table("connector_watermarks")
    op.drop_index("ix_conv_messages_tenant", table_name="conversation_messages")
    op.drop_index("ix_conv_messages_session_seq", table_name="conversation_messages")
    op.drop_table("conversation_messages")
    op.drop_index("ix_conversations_org_ws_updated", table_name="conversations")
    op.drop_table("conversations")
