"""Playlist-library request and response schemas."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field

from yubal_api.db.subscription import SubscriptionType
from yubal_api.domain.job import Job
from yubal_api.schemas.types import UTCDateTime

CatalogStatus = Literal[
    "unknown",
    "missing",
    "queued",
    "downloaded",
    "failed",
    "replacing",
]


class CatalogCountsResponse(BaseModel):
    """Effective membership counts for one subscription."""

    total: int
    unknown: int
    missing: int
    queued: int
    downloaded: int
    failed: int
    replacing: int


class SubscriptionOverview(BaseModel):
    """A subscription with catalog and durable-job summary data."""

    id: UUID
    type: SubscriptionType
    url: str = Field(json_schema_extra={"format": "uri"})
    name: str
    enabled: bool
    max_items: int | None
    thumbnail_url: str | None = Field(default=None, json_schema_extra={"format": "uri"})
    created_at: UTCDateTime
    last_synced_at: UTCDateTime | None
    catalog_counts: CatalogCountsResponse
    current_job: Job | None
    last_completed_job: Job | None


class SubscriptionOverviewList(BaseModel):
    """Bulk subscription overview response."""

    items: list[SubscriptionOverview]


class TrackItem(BaseModel):
    """Browser-safe effective catalog row with no storage path."""

    position: int
    video_id: str
    title: str
    artist: str
    album: str | None
    album_artist: str | None
    year: int | None
    duration_seconds: int | None
    thumbnail_url: str | None
    download_status: CatalogStatus
    available_locally: bool
    last_error: str | None
    codec: str | None
    bitrate_kbps: float | None
    sample_rate_hz: int | None
    channels: int | None
    measured_at: datetime | None
    downloaded_at: datetime | None
    updated_at: datetime


class TrackPageResponse(BaseModel):
    """A bounded ordered page of effective playlist rows."""

    items: list[TrackItem]
    total: int
    offset: int
    limit: int


class JobActionResponse(BaseModel):
    """Durable enqueue result for one track or subscription."""

    job_id: str
    deduplicated: bool


class CatalogBootstrapResponse(BaseModel):
    """Durable enqueue result for the enabled-subscription bootstrap."""

    job_ids: list[str]
    deduplicated: bool
