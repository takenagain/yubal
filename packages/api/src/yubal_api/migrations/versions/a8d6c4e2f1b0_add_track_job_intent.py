"""Persist canonical individual-track job intent.

Revision ID: a8d6c4e2f1b0
Revises: f4a8b1c9d2e3
Create Date: 2026-07-27 00:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "a8d6c4e2f1b0"
down_revision: str | Sequence[str] | None = "f4a8b1c9d2e3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_INDEX_NAME = "ix_jobs_track_video_id"
_FOREIGN_KEY_NAME = "fk_jobs_track_video_id_tracks"


def upgrade() -> None:
    """Add nullable canonical track identity and normalize dormant legacy flags."""
    with op.batch_alter_table("jobs") as batch_op:
        batch_op.add_column(sa.Column("track_video_id", sa.String(), nullable=True))
        batch_op.create_foreign_key(
            _FOREIGN_KEY_NAME,
            "tracks",
            ["track_video_id"],
            ["video_id"],
        )
        batch_op.create_index(_INDEX_NAME, ["track_video_id"], unique=False)
    op.execute(
        sa.text(
            "UPDATE jobs SET replace_existing = 0 "
            "WHERE replace_existing = 1 AND track_video_id IS NULL"
        )
    )


def downgrade() -> None:
    """Remove individual-track identity while retaining normalized legacy rows."""
    with op.batch_alter_table("jobs") as batch_op:
        batch_op.drop_index(_INDEX_NAME)
        batch_op.drop_constraint(_FOREIGN_KEY_NAME, type_="foreignkey")
        batch_op.drop_column("track_video_id")
