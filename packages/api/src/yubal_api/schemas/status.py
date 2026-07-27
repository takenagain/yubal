"""Watcher-equivalent backup status schemas."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

from yubal_api.schemas.cookies import CookiesStatusResponse


class BatchStatus(BaseModel):
    """Counts and progress for the watcher's current FIFO batch."""

    job_ids: list[str]
    total: int
    completed: int
    active: int
    pending: int
    failed: int
    cancelled: int
    processed: int
    capped: int
    overall_progress: float


class CurrentJobStatus(BaseModel):
    """Path-free presentation of the currently executing job."""

    id: str
    subscription_id: UUID | None
    title: str
    status: str
    phase: str
    progress: float
    max_items: int | None


class QueuedJobStatus(BaseModel):
    """Path-free presentation of one pending FIFO item."""

    id: str
    subscription_id: UUID | None
    title: str
    status: Literal["pending"] = "pending"
    max_items: int | None


class CurrentTrackStatus(BaseModel):
    """The newest track-progress event in the active log session."""

    title: str
    artist: str
    current: int
    total: int


class LatestQualityStatus(BaseModel):
    """Newest available locally measured output."""

    video_id: str
    title: str
    artist: str
    codec: str | None
    bitrate_kbps: float | None
    sample_rate_hz: int | None
    channels: int | None
    measured_at: datetime


class QualityGuardStatus(BaseModel):
    """Allowlisted public projection of the external quality guard."""

    state: Literal[
        "starting",
        "armed",
        "waiting_for_api",
        "triggered",
        "stopped",
        "unavailable",
    ]
    threshold_kbps: float | None = None
    required_streak: int | None = None
    consecutive_low: int | None = None
    last_bitrate_kbps: float | None = None
    last_measured_at: datetime | None = None


class BackupStatusResponse(BaseModel):
    """Single polling snapshot used alongside the existing SSE streams."""

    batch: BatchStatus
    current_job: CurrentJobStatus | None
    current_track: CurrentTrackStatus | None
    next_jobs: list[QueuedJobStatus]
    latest_quality: LatestQualityStatus | None
    quality_guard: QualityGuardStatus
    cookies: CookiesStatusResponse
