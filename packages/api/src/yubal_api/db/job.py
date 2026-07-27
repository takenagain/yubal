"""Database model for persisted download jobs."""

from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Boolean, Column, Integer, String, false
from sqlmodel import Field, SQLModel
from yubal import AudioCodec, PhaseStats

from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import ContentInfo, Job


def _as_utc(value: datetime | None) -> datetime | None:
    """Restore SQLite's timezone-naive timestamps as UTC."""
    if value is not None and value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value


class JobRecord(SQLModel, table=True):
    """Persisted representation of a download job."""

    __tablename__ = "jobs"

    id: str = Field(primary_key=True)
    fifo_sequence: int | None = Field(
        default=None,
        sa_column=Column(Integer, autoincrement=True, unique=True, nullable=False),
    )
    url: str
    audio_format: str
    max_items: int | None = None
    no_cache: bool = False
    track_video_id: str | None = Field(
        default=None,
        foreign_key="tracks.video_id",
        index=True,
    )
    replace_existing: bool = Field(
        default=False,
        sa_column=Column(Boolean, nullable=False, server_default=false()),
    )
    subscription_id: UUID | None = Field(default=None, foreign_key="subscriptions.id")
    source: str
    mode: str = Field(
        default=JobMode.DOWNLOAD.value,
        sa_column=Column(
            String,
            nullable=False,
            server_default=JobMode.DOWNLOAD.value,
        ),
    )
    status: str
    progress: float = 0.0
    content_info_json: str | None = None
    download_stats_json: str | None = None
    created_at: datetime
    started_at: datetime | None = None
    completed_at: datetime | None = None

    @classmethod
    def from_domain(cls, job: Job, *, fifo_sequence: int) -> "JobRecord":
        """Build a record from the current domain model."""
        return cls(
            id=job.id,
            fifo_sequence=fifo_sequence,
            url=job.url,
            audio_format=job.audio_format.value,
            max_items=job.max_items,
            no_cache=job.no_cache,
            track_video_id=job.track_video_id,
            replace_existing=job.replace_existing,
            subscription_id=job.subscription_id,
            source=job.source.value,
            mode=job.mode.value,
            status=job.status.value,
            progress=job.progress,
            content_info_json=(
                job.content_info.model_dump_json()
                if job.content_info is not None
                else None
            ),
            download_stats_json=(
                job.download_stats.model_dump_json()
                if job.download_stats is not None
                else None
            ),
            created_at=job.created_at,
            started_at=job.started_at,
            completed_at=job.completed_at,
        )

    def to_domain(self) -> Job:
        """Restore a domain job from persisted values."""
        return Job(
            id=self.id,
            url=self.url,
            audio_format=AudioCodec(self.audio_format),
            max_items=self.max_items,
            no_cache=self.no_cache,
            track_video_id=self.track_video_id,
            replace_existing=self.replace_existing,
            subscription_id=self.subscription_id,
            source=JobSource(self.source),
            mode=JobMode(self.mode),
            status=JobStatus(self.status),
            progress=self.progress,
            content_info=(
                ContentInfo.model_validate_json(self.content_info_json)
                if self.content_info_json is not None
                else None
            ),
            download_stats=(
                PhaseStats.model_validate_json(self.download_stats_json)
                if self.download_stats_json is not None
                else None
            ),
            created_at=_as_utc(self.created_at),
            started_at=_as_utc(self.started_at),
            completed_at=_as_utc(self.completed_at),
        )

    def update_from_domain(self, job: Job) -> None:
        """Update the record's mutable values from a domain job."""
        self.url = job.url
        self.audio_format = job.audio_format.value
        self.max_items = job.max_items
        self.no_cache = job.no_cache
        self.track_video_id = job.track_video_id
        self.replace_existing = job.replace_existing
        self.subscription_id = job.subscription_id
        self.source = job.source.value
        self.mode = job.mode.value
        self.status = job.status.value
        self.progress = job.progress
        self.content_info_json = (
            job.content_info.model_dump_json() if job.content_info is not None else None
        )
        self.download_stats_json = (
            job.download_stats.model_dump_json()
            if job.download_stats is not None
            else None
        )
        self.created_at = job.created_at
        self.started_at = job.started_at
        self.completed_at = job.completed_at


class JobFifoSequence(SQLModel, table=True):
    """Append-only SQLite allocator for durable FIFO sequence values."""

    __tablename__ = "job_fifo_sequences"
    __table_args__ = {"sqlite_autoincrement": True}

    id: int | None = Field(default=None, primary_key=True)
