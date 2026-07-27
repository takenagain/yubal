"""Core domain models for the API."""

from datetime import UTC, datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from yubal import AudioCodec, ContentKind, PhaseStats

from yubal_api.domain.enums import JobMode, JobSource, JobStatus


class ContentInfo(BaseModel):
    """Information about downloaded content (album, playlist, or track)."""

    title: str
    artist: str
    year: int | None = None
    track_count: int | None = None
    playlist_id: str = ""
    url: str | None = Field(default=None, json_schema_extra={"format": "uri"})
    thumbnail_url: str | None = Field(default=None, json_schema_extra={"format": "uri"})
    audio_codec: str | None = None  # e.g. "opus", "mp3"
    audio_bitrate: int | None = None  # kbps, e.g. 128
    kind: ContentKind = ContentKind.PLAYLIST


class Job(BaseModel):
    """A background sync job."""

    model_config = ConfigDict(validate_assignment=True)

    id: str
    url: str = Field(json_schema_extra={"format": "uri"})
    audio_format: AudioCodec = AudioCodec.OPUS
    max_items: int | None = None
    no_cache: bool = False
    track_video_id: str | None = None
    replace_existing: bool = False
    subscription_id: UUID | None = None
    source: JobSource = JobSource.MANUAL
    mode: JobMode = JobMode.DOWNLOAD
    status: JobStatus = JobStatus.PENDING
    progress: float = 0.0
    content_info: ContentInfo | None = None
    download_stats: PhaseStats | None = None
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    started_at: datetime | None = None
    completed_at: datetime | None = None

    @field_validator("track_video_id")
    @classmethod
    def validate_track_video_id(cls, value: str | None) -> str | None:
        """Keep persisted source identity safe to embed in a YouTube watch URL."""
        if value is None:
            return None
        if not value or any(
            character not in "abcdefghijklmnopqrstuvwxyz"
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
            for character in value
        ):
            raise ValueError("track_video_id must be a non-empty URL-safe video ID")
        return value

    @model_validator(mode="after")
    def validate_track_intent(self) -> "Job":
        """Reject combinations that cannot be dispatched safely."""
        if self.replace_existing and self.track_video_id is None:
            raise ValueError("replace_existing requires track_video_id")
        if self.track_video_id is not None and self.mode is JobMode.CATALOG:
            raise ValueError("mode CATALOG cannot be used with track_video_id")
        return self
