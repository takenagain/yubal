"""Database models for the durable playlist track catalog."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import CheckConstraint
from sqlmodel import Field, SQLModel

CATALOG_DOWNLOAD_STATUSES = (
    "unknown",
    "missing",
    "queued",
    "downloaded",
    "failed",
    "replacing",
)


def utc_now() -> datetime:
    """Return a timezone-aware UTC timestamp for persisted catalog rows."""
    return datetime.now(UTC)


class TrackRecord(SQLModel, table=True):
    """Canonical metadata and local-download facts for one source video."""

    __tablename__ = "tracks"
    __table_args__ = (
        CheckConstraint(
            "download_status IN "
            "('unknown', 'missing', 'queued', 'downloaded', 'failed', 'replacing')",
            name="ck_tracks_download_status",
        ),
    )

    video_id: str = Field(primary_key=True)
    title: str
    artist: str
    album: str | None = None
    album_artist: str | None = None
    year: int | None = None
    duration_seconds: int | None = None
    thumbnail_url: str | None = None
    output_path: str | None = None
    download_status: str = Field(default="unknown", index=True)
    last_error: str | None = None
    codec: str | None = None
    bitrate_kbps: float | None = None
    sample_rate_hz: int | None = None
    channels: int | None = None
    measured_at: datetime | None = None
    downloaded_at: datetime | None = None
    updated_at: datetime = Field(default_factory=utc_now)


class SubscriptionTrackRecord(SQLModel, table=True):
    """An ordered playlist membership pointing at a canonical track row."""

    __tablename__ = "subscription_tracks"

    subscription_id: UUID = Field(
        foreign_key="subscriptions.id",
        primary_key=True,
        ondelete="CASCADE",
    )
    position: int = Field(primary_key=True)
    video_id: str = Field(foreign_key="tracks.video_id", index=True)
    seen_at: datetime = Field(default_factory=utc_now)
