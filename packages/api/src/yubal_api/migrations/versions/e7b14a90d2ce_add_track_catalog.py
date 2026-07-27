"""Add playlist track catalog.

Revision ID: e7b14a90d2ce
Revises: c2f9e31a7b44
Create Date: 2026-07-27 00:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e7b14a90d2ce"
down_revision: str | Sequence[str] | None = "c2f9e31a7b44"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create canonical tracks and ordered subscription memberships."""
    op.create_table(
        "tracks",
        sa.Column("video_id", sa.String(), nullable=False),
        sa.Column("title", sa.String(), nullable=False),
        sa.Column("artist", sa.String(), nullable=False),
        sa.Column("album", sa.String(), nullable=True),
        sa.Column("album_artist", sa.String(), nullable=True),
        sa.Column("year", sa.Integer(), nullable=True),
        sa.Column("duration_seconds", sa.Integer(), nullable=True),
        sa.Column("thumbnail_url", sa.String(), nullable=True),
        sa.Column("output_path", sa.String(), nullable=True),
        sa.Column("download_status", sa.String(), nullable=False),
        sa.Column("last_error", sa.String(), nullable=True),
        sa.Column("codec", sa.String(), nullable=True),
        sa.Column("bitrate_kbps", sa.Float(), nullable=True),
        sa.Column("sample_rate_hz", sa.Integer(), nullable=True),
        sa.Column("channels", sa.Integer(), nullable=True),
        sa.Column("measured_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("downloaded_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.CheckConstraint(
            "download_status IN "
            "('unknown', 'missing', 'queued', 'downloaded', 'failed', 'replacing')",
            name="ck_tracks_download_status",
        ),
        sa.PrimaryKeyConstraint("video_id"),
    )
    op.create_index("ix_tracks_download_status", "tracks", ["download_status"])
    op.create_table(
        "subscription_tracks",
        sa.Column("subscription_id", sa.Uuid(), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("video_id", sa.String(), nullable=False),
        sa.Column("seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(
            ["subscription_id"], ["subscriptions.id"], ondelete="CASCADE"
        ),
        sa.ForeignKeyConstraint(["video_id"], ["tracks.video_id"]),
        sa.PrimaryKeyConstraint("subscription_id", "position"),
    )
    op.create_index(
        "ix_subscription_tracks_video_id",
        "subscription_tracks",
        ["video_id"],
    )


def downgrade() -> None:
    """Remove catalog tables without altering existing subscriptions or jobs."""
    op.drop_index("ix_subscription_tracks_video_id", table_name="subscription_tracks")
    op.drop_table("subscription_tracks")
    op.drop_index("ix_tracks_download_status", table_name="tracks")
    op.drop_table("tracks")
