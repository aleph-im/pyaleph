"""Add partial index for unconfirmed message keyset pagination

Revision ID: a7d2e9c4b6f1
Revises: c5e1a9b3d724
Create Date: 2026-11-19

The packer walks unconfirmed messages ordered by reception_time and item_hash.
A partial composite index keeps that cursor query from scanning the full
messages table when the unconfirmed backlog grows.

If a previous CREATE INDEX CONCURRENTLY attempt failed, PostgreSQL can leave an
INVALID index behind. IF NOT EXISTS would then skip the rebuild, so operators
should check pg_index.indisvalid and drop the index before retrying.
"""

from alembic import op
from sqlalchemy import text

revision = "a7d2e9c4b6f1"
down_revision = "c5e1a9b3d724"
branch_labels = None
depends_on = None

INDEX_NAME = "ix_messages_unconfirmed_reception_time_item_hash"


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(
            text(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX_NAME} "
                "ON messages (reception_time, item_hash) "
                "WHERE signature IS NOT NULL AND first_confirmed_at IS NULL"
            )
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(text(f"DROP INDEX CONCURRENTLY IF EXISTS {INDEX_NAME}"))
