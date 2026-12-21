"""Security & persistence hardening: revoked_tokens, tenant-scoped conversation PK, unique seq_index, watermark cursor Text.

Revision ID: 0003_security_persistence
Revises: 0002_tenant_persistence
Create Date: 2026-12-21 10:45:00+00:00
"""
from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0003_security_persistence"
down_revision: Union[str, Sequence[str], None] = "0002_tenant_persistence"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    dialect = getattr(bind.dialect, "name", "")
    inspector = sa.inspect(bind)

    op.create_table(
        "revoked_tokens",
        sa.Column("jti", sa.String(length=256), nullable=False),
        sa.Column("expires_at", sa.Float(), nullable=False),
        sa.Column("revoked_at", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("jti"),
    )
    op.create_index("ix_revoked_tokens_expires_at", "revoked_tokens", ["expires_at"], unique=False)

    with op.batch_alter_table("connector_watermarks") as batch_op:
        batch_op.alter_column(
            "cursor",
            existing_type=sa.String(length=128),
            type_=sa.Text(),
            existing_nullable=True,
        )

    if dialect == "sqlite":
        op.execute(sa.text("PRAGMA foreign_keys=OFF"))
        op.create_table(
            "_conversations_v3",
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
            sa.PrimaryKeyConstraint("org_id", "workspace_id", "session_id", name="pk_conversations_tenant_session"),
        )
        op.execute(
            sa.text(
                "INSERT INTO _conversations_v3 "
                "(session_id, org_id, workspace_id, created_by_user_id, visibility, title, created_at, updated_at) "
                "SELECT session_id, org_id, workspace_id, created_by_user_id, visibility, title, created_at, updated_at "
                "FROM conversations"
            )
        )
        op.create_table(
            "_conversation_messages_v3",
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
                ["org_id", "workspace_id", "session_id"],
                ["_conversations_v3.org_id", "_conversations_v3.workspace_id", "_conversations_v3.session_id"],
                name="fk_conv_messages_conversation",
                ondelete="CASCADE",
            ),
            sa.PrimaryKeyConstraint("message_id"),
            sa.UniqueConstraint("org_id", "workspace_id", "session_id", "seq_index", name="uq_conv_messages_tenant_seq"),
        )
        op.execute(
            sa.text(
                "INSERT INTO _conversation_messages_v3 "
                "(message_id, session_id, org_id, workspace_id, seq_index, role, content, timestamp, metadata_json) "
                "SELECT message_id, session_id, org_id, workspace_id, seq_index, role, content, timestamp, metadata_json "
                "FROM conversation_messages"
            )
        )
        op.drop_table("conversation_messages")
        op.drop_table("conversations")
        op.rename_table("_conversations_v3", "conversations")
        op.rename_table("_conversation_messages_v3", "conversation_messages")
        op.create_index(
            "ix_conversations_org_ws_updated",
            "conversations",
            ["org_id", "workspace_id", "updated_at"],
            unique=False,
        )
        op.create_index(
            "ix_conv_messages_tenant",
            "conversation_messages",
            ["org_id", "workspace_id"],
            unique=False,
        )
        op.execute(sa.text("PRAGMA foreign_keys=ON"))
        return

    for fk in inspector.get_foreign_keys("conversation_messages"):
        if fk.get("referred_table") == "conversations" and fk.get("name"):
            op.drop_constraint(fk["name"], "conversation_messages", type_="foreignkey")

    pk_info = inspector.get_pk_constraint("conversations")
    if pk_info and pk_info.get("name"):
        op.drop_constraint(pk_info["name"], "conversations", type_="primary")

    idx_names = {idx["name"] for idx in inspector.get_indexes("conversation_messages")}
    if "ix_conv_messages_session_seq" in idx_names:
        op.drop_index("ix_conv_messages_session_seq", table_name="conversation_messages")

    op.create_primary_key(
        "pk_conversations_tenant_session",
        "conversations",
        ["org_id", "workspace_id", "session_id"],
    )
    op.create_unique_constraint(
        "uq_conv_messages_tenant_seq",
        "conversation_messages",
        ["org_id", "workspace_id", "session_id", "seq_index"],
    )
    op.create_foreign_key(
        "fk_conv_messages_conversation",
        "conversation_messages",
        "conversations",
        ["org_id", "workspace_id", "session_id"],
        ["org_id", "workspace_id", "session_id"],
        ondelete="CASCADE",
    )


def downgrade() -> None:
    bind = op.get_bind()
    dialect = getattr(bind.dialect, "name", "")
    inspector = sa.inspect(bind)

    if dialect == "sqlite":
        op.execute(sa.text("PRAGMA foreign_keys=OFF"))
        op.create_table(
            "_conversations_v2",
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
        op.execute(
            sa.text(
                "INSERT INTO _conversations_v2 "
                "(session_id, org_id, workspace_id, created_by_user_id, visibility, title, created_at, updated_at) "
                "SELECT session_id, org_id, workspace_id, created_by_user_id, visibility, title, created_at, updated_at "
                "FROM conversations"
            )
        )
        op.create_table(
            "_conversation_messages_v2",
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
                ["_conversations_v2.session_id"],
                ondelete="CASCADE",
            ),
            sa.PrimaryKeyConstraint("message_id"),
        )
        op.execute(
            sa.text(
                "INSERT INTO _conversation_messages_v2 "
                "(message_id, session_id, org_id, workspace_id, seq_index, role, content, timestamp, metadata_json) "
                "SELECT message_id, session_id, org_id, workspace_id, seq_index, role, content, timestamp, metadata_json "
                "FROM conversation_messages"
            )
        )
        op.drop_table("conversation_messages")
        op.drop_table("conversations")
        op.rename_table("_conversations_v2", "conversations")
        op.rename_table("_conversation_messages_v2", "conversation_messages")
        op.create_index(
            "ix_conversations_org_ws_updated",
            "conversations",
            ["org_id", "workspace_id", "updated_at"],
            unique=False,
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
        op.execute(sa.text("PRAGMA foreign_keys=ON"))
    else:
        for fk in inspector.get_foreign_keys("conversation_messages"):
            if fk.get("referred_table") == "conversations" and fk.get("name"):
                op.drop_constraint(fk["name"], "conversation_messages", type_="foreignkey")
        uq_names = {uq["name"] for uq in inspector.get_unique_constraints("conversation_messages")}
        if "uq_conv_messages_tenant_seq" in uq_names:
            op.drop_constraint("uq_conv_messages_tenant_seq", "conversation_messages", type_="unique")
        pk_info = inspector.get_pk_constraint("conversations")
        if pk_info and pk_info.get("name"):
            op.drop_constraint(pk_info["name"], "conversations", type_="primary")

        op.create_primary_key("conversations_pkey", "conversations", ["session_id"])
        op.create_index("ix_conv_messages_session_seq", "conversation_messages", ["session_id", "seq_index"], unique=False)
        op.create_foreign_key(
            "conversation_messages_session_id_fkey",
            "conversation_messages",
            "conversations",
            ["session_id"],
            ["session_id"],
            ondelete="CASCADE",
        )

    with op.batch_alter_table("connector_watermarks") as batch_op:
        batch_op.alter_column(
            "cursor",
            existing_type=sa.Text(),
            type_=sa.String(length=128),
            existing_nullable=True,
        )

    op.drop_index("ix_revoked_tokens_expires_at", table_name="revoked_tokens")
    op.drop_table("revoked_tokens")
