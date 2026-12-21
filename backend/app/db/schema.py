from __future__ import annotations

from sqlalchemy import (
    Column,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    PrimaryKeyConstraint,
    String,
    Table,
    Text,
    UniqueConstraint,
)


def build_control_plane_metadata() -> tuple[MetaData, dict[str, Table]]:
    """Build SQLAlchemy Core metadata for control-plane identity, RBAC, and tenant persistence tables."""
    md = MetaData()

    organizations = Table(
        "organizations",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("slug", String(64), nullable=False, unique=True),
        Column("name", String(160), nullable=False),
        Column("status", String(32), nullable=False, default="active"),
        Column("allowed_oidc_issuer", String(512), nullable=True),
        Column("allowed_entra_tid", String(128), nullable=True),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
    )

    users = Table(
        "users",
        md,
        Column("user_id", String(64), primary_key=True),
        Column("oidc_issuer", String(512), nullable=False),
        Column("oidc_sub", String(256), nullable=False),
        Column("email", String(320), nullable=True),
        Column("display_name", String(200), nullable=True),
        Column("platform_role", String(64), nullable=True),
        Column("status", String(32), nullable=False, default="active"),
        Column("tokens_valid_after", Float, nullable=False, default=0.0),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        UniqueConstraint("oidc_issuer", "oidc_sub", name="uq_user_issuer_sub"),
    )

    workspaces = Table(
        "workspaces",
        md,
        Column("workspace_id", String(64), primary_key=True),
        Column("org_id", String(64), ForeignKey("organizations.org_id"), nullable=False),
        Column("slug", String(64), nullable=False),
        Column("name", String(160), nullable=False),
        Column("classification", String(32), nullable=False, default="standard"),
        Column("status", String(32), nullable=False, default="active"),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        UniqueConstraint("org_id", "slug", name="uq_workspace_org_slug"),
        UniqueConstraint("org_id", "workspace_id", name="uq_workspace_org_ws"),
        Index("ix_workspaces_org_status", "org_id", "status"),
    )

    organization_memberships = Table(
        "organization_memberships",
        md,
        Column("org_id", String(64), ForeignKey("organizations.org_id"), primary_key=True),
        Column("user_id", String(64), ForeignKey("users.user_id"), primary_key=True),
        Column("org_role", String(64), nullable=False),
        Column("status", String(32), nullable=False, default="active"),
        Column("invited_by", String(64), nullable=True),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        Index("ix_org_mem_user_status", "user_id", "status"),
    )

    workspace_memberships = Table(
        "workspace_memberships",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("workspace_id", String(64), primary_key=True),
        Column("user_id", String(64), primary_key=True),
        Column("ws_role", String(64), nullable=False),
        Column("status", String(32), nullable=False, default="active"),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        ForeignKeyConstraint(
            ["org_id", "user_id"],
            ["organization_memberships.org_id", "organization_memberships.user_id"],
            name="fk_ws_mem_org_mem",
        ),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_ws_mem_workspace",
        ),
        Index("ix_ws_mem_user_status", "user_id", "status"),
    )

    conversations = Table(
        "conversations",
        md,
        Column("session_id", String(64), nullable=False),
        Column("org_id", String(64), nullable=False),
        Column("workspace_id", String(64), nullable=False),
        Column("created_by_user_id", String(64), nullable=True),
        Column("visibility", String(32), nullable=False, default="workspace"),
        Column("title", String(256), nullable=False),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        PrimaryKeyConstraint("org_id", "workspace_id", "session_id", name="pk_conversations_tenant_session"),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_conversations_workspace",
        ),
        Index("ix_conversations_org_ws_updated", "org_id", "workspace_id", "updated_at"),
    )

    conversation_messages = Table(
        "conversation_messages",
        md,
        Column("message_id", String(64), primary_key=True),
        Column("session_id", String(64), nullable=False),
        Column("org_id", String(64), nullable=False),
        Column("workspace_id", String(64), nullable=False),
        Column("seq_index", Integer, nullable=False),
        Column("role", String(32), nullable=False),
        Column("content", Text, nullable=False),
        Column("timestamp", String(40), nullable=False),
        Column("metadata_json", Text, nullable=False, default="{}"),
        ForeignKeyConstraint(
            ["org_id", "workspace_id", "session_id"],
            ["conversations.org_id", "conversations.workspace_id", "conversations.session_id"],
            name="fk_conv_messages_conversation",
            ondelete="CASCADE",
        ),
        UniqueConstraint("org_id", "workspace_id", "session_id", "seq_index", name="uq_conv_messages_tenant_seq"),
        Index("ix_conv_messages_tenant", "org_id", "workspace_id"),
    )

    connector_watermarks = Table(
        "connector_watermarks",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("workspace_id", String(64), primary_key=True),
        Column("provider", String(32), primary_key=True),
        Column("cursor", Text, nullable=True),
        Column("target_cursors_json", Text, nullable=False, default="{}"),
        Column("last_sync_at", String(40), nullable=True),
        Column("last_attempt_at", String(40), nullable=True),
        Column("last_error", Text, nullable=True),
        Column("last_records_valid", Integer, nullable=False, default=0),
        Column("last_records_updated", Integer, nullable=False, default=0),
        Column("updated_at", String(40), nullable=False),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_connector_watermarks_workspace",
        ),
    )

    workspace_settings = Table(
        "workspace_settings",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("workspace_id", String(64), primary_key=True),
        Column("ollama_model", String(128), nullable=True),
        Column("extraction_mode", String(32), nullable=True),
        Column("synthesis_mode", String(32), nullable=True),
        Column("updated_by_user_id", String(64), nullable=True),
        Column("updated_at", String(40), nullable=False),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_workspace_settings_workspace",
        ),
    )

    audit_events = Table(
        "audit_events",
        md,
        Column("audit_id", String(64), primary_key=True),
        Column("org_id", String(64), nullable=True),
        Column("workspace_id", String(64), nullable=True),
        Column("actor_principal_id", String(128), nullable=False),
        Column("actor_type", String(32), nullable=False),
        Column("action", String(128), nullable=False),
        Column("resource_type", String(64), nullable=False),
        Column("resource_id", String(128), nullable=False),
        Column("outcome", String(32), nullable=False),
        Column("correlation_id", String(64), nullable=True),
        Column("metadata_json", Text, nullable=False, default="{}"),
        Column("created_at", String(40), nullable=False),
        Index("ix_audit_events_tenant_created", "org_id", "workspace_id", "created_at"),
        Index("ix_audit_events_corr", "correlation_id"),
    )

    revoked_tokens = Table(
        "revoked_tokens",
        md,
        Column("jti", String(256), primary_key=True),
        Column("expires_at", Float, nullable=False),
        Column("revoked_at", Float, nullable=False),
        Index("ix_revoked_tokens_expires_at", "expires_at"),
    )

    background_jobs = Table(
        "background_jobs",
        md,
        Column("job_id", String(64), primary_key=True),
        Column("org_id", String(64), nullable=False),
        Column("workspace_id", String(64), nullable=False),
        Column("job_type", String(64), nullable=False),
        Column("status", String(32), nullable=False, default="queued"),
        Column("stage", String(48), nullable=False, default="queued"),
        Column("idempotency_key", String(128), nullable=True),
        Column("created_by_user_id", String(64), nullable=True),
        Column("created_by_type", String(32), nullable=False, default="system"),
        Column("correlation_id", String(64), nullable=True),
        Column("payload_json", Text, nullable=False, default="{}"),
        Column("result_json", Text, nullable=True),
        Column("error_summary", Text, nullable=True),
        Column("progress_current", Integer, nullable=False, default=0),
        Column("progress_total", Integer, nullable=False, default=0),
        Column("attempts", Integer, nullable=False, default=0),
        Column("max_attempts", Integer, nullable=False, default=3),
        Column("next_run_at", Float, nullable=False),
        Column("worker_id", String(64), nullable=True),
        Column("lease_expires_at", Float, nullable=True),
        Column("started_at", String(40), nullable=True),
        Column("completed_at", String(40), nullable=True),
        Column("created_at", String(40), nullable=False),
        Column("updated_at", String(40), nullable=False),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_background_jobs_workspace",
        ),
        UniqueConstraint(
            "org_id",
            "workspace_id",
            "job_type",
            "idempotency_key",
            name="uq_background_jobs_idempotency",
        ),
        Index("ix_bg_jobs_claim", "status", "next_run_at"),
        Index("ix_bg_jobs_tenant_created", "org_id", "workspace_id", "created_at"),
    )

    background_job_attempts = Table(
        "background_job_attempts",
        md,
        Column("attempt_id", String(64), primary_key=True),
        Column("job_id", String(64), ForeignKey("background_jobs.job_id", ondelete="CASCADE"), nullable=False),
        Column("org_id", String(64), nullable=False),
        Column("workspace_id", String(64), nullable=False),
        Column("attempt_number", Integer, nullable=False),
        Column("worker_id", String(64), nullable=False),
        Column("outcome", String(32), nullable=False),
        Column("stage", String(48), nullable=False),
        Column("error", Text, nullable=True),
        Column("started_at", String(40), nullable=False),
        Column("finished_at", String(40), nullable=True),
        Index("ix_bg_job_attempts_job", "job_id", "attempt_number"),
    )

    source_embeddings = Table(
        "source_embeddings",
        md,
        Column("org_id", String(64), primary_key=True),
        Column("workspace_id", String(64), primary_key=True),
        Column("source_id", String(128), primary_key=True),
        Column("embedding_model", String(128), nullable=False),
        Column("dimensions", Integer, nullable=False),
        Column("content_hash", String(128), nullable=False),
        Column("vector_json", Text, nullable=False),
        Column("valid_from", String(40), nullable=True),
        Column("valid_to", String(40), nullable=True),
        Column("tx_from", String(40), nullable=False),
        Column("tx_to", String(40), nullable=True),
        Column("is_current", Integer, nullable=False, default=1),
        Column("updated_at", String(40), nullable=False),
        ForeignKeyConstraint(
            ["org_id", "workspace_id"],
            ["workspaces.org_id", "workspaces.workspace_id"],
            name="fk_source_embeddings_workspace",
        ),
        Index("ix_source_embeddings_tenant_tx", "org_id", "workspace_id", "is_current", "tx_from"),
    )

    return md, {
        "organizations": organizations,
        "users": users,
        "workspaces": workspaces,
        "organization_memberships": organization_memberships,
        "workspace_memberships": workspace_memberships,
        "conversations": conversations,
        "conversation_messages": conversation_messages,
        "connector_watermarks": connector_watermarks,
        "workspace_settings": workspace_settings,
        "audit_events": audit_events,
        "revoked_tokens": revoked_tokens,
        "background_jobs": background_jobs,
        "background_job_attempts": background_job_attempts,
        "source_embeddings": source_embeddings,
    }
