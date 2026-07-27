"""Browser-safe playlist-library projection and durable action service."""

import re
from collections import defaultdict
from datetime import datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import cast
from uuid import UUID

from yubal_api.api.exceptions import (
    SubscriptionNotFoundError,
    TrackMembershipNotFoundError,
)
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.db.track import TrackRecord
from yubal_api.db.track_repository import SubscriptionTrack, TrackRepository
from yubal_api.domain.enums import JobStatus
from yubal_api.domain.job import Job
from yubal_api.schemas.library import (
    CatalogCountsResponse,
    CatalogStatus,
    SubscriptionOverview,
    TrackItem,
    TrackPageResponse,
)
from yubal_api.schemas.status import LatestQualityStatus
from yubal_api.services.catalog_bootstrap import CatalogBootstrap
from yubal_api.services.job_executor import JobExecutor
from yubal_api.services.job_store import JobStore
from yubal_api.services.protocols import JobCreateResult

_RUNNING = {
    JobStatus.FETCHING_INFO,
    JobStatus.DOWNLOADING,
    JobStatus.IMPORTING,
}
_ERROR_LIMIT = 500


class LibraryService:
    """Project persistent catalog rows through current filesystem reality."""

    def __init__(
        self,
        subscriptions: SubscriptionRepository,
        tracks: TrackRepository,
        jobs: JobStore,
        executor: JobExecutor,
        catalog_bootstrap: CatalogBootstrap,
        base_path: Path,
    ) -> None:
        self._subscriptions = subscriptions
        self._tracks = tracks
        self._jobs = jobs
        self._executor = executor
        self._catalog_bootstrap = catalog_bootstrap
        self._base_path = base_path

    def list_subscriptions(
        self,
        *,
        enabled: bool | None = None,
        type: SubscriptionType | None = None,
    ) -> list[SubscriptionOverview]:
        """Build every overview from one subscription, membership, and job scan."""
        subscriptions = self._subscriptions.list(enabled=enabled, type=type)
        memberships: dict[UUID, list[SubscriptionTrack]] = defaultdict(list)
        for track in self._tracks.list_all_subscription_tracks():
            memberships[track.subscription_id].append(track)
        jobs: dict[UUID, list[Job]] = defaultdict(list)
        for job in self._jobs.get_all():
            if job.subscription_id is not None:
                jobs[job.subscription_id].append(job)
        return [
            self._subscription_overview(
                subscription,
                memberships.get(subscription.id, []),
                jobs.get(subscription.id, []),
            )
            for subscription in subscriptions
        ]

    def get_subscription(self, subscription_id: UUID) -> SubscriptionOverview:
        """Return one subscription's effective overview."""
        subscription = self._subscriptions.get(subscription_id)
        if subscription is None:
            raise SubscriptionNotFoundError(subscription_id)
        memberships = self._tracks.list_subscription_tracks(subscription_id).items
        jobs = [
            job
            for job in self._jobs.get_all()
            if job.subscription_id == subscription_id
        ]
        return self._subscription_overview(subscription, memberships, jobs)

    def list_tracks(
        self,
        subscription_id: UUID,
        *,
        q: str | None,
        status: str | None,
        quality_below: float | None,
        offset: int,
        limit: int,
    ) -> TrackPageResponse:
        """Filter and paginate effective rows after checking local files."""
        if self._subscriptions.get(subscription_id) is None:
            raise SubscriptionNotFoundError(subscription_id)
        effective = [
            self._effective_track(track)
            for track in self._tracks.list_subscription_tracks(subscription_id).items
        ]
        if q:
            needle = q.casefold()
            effective = [
                item
                for item in effective
                if any(
                    needle in (value or "").casefold()
                    for value in (item.title, item.artist, item.album)
                )
            ]
        if status is not None:
            effective = [item for item in effective if item.download_status == status]
        if quality_below is not None:
            effective = [
                item
                for item in effective
                if item.available_locally
                and item.bitrate_kbps is not None
                and item.bitrate_kbps < quality_below
            ]
        return TrackPageResponse(
            items=effective[offset : offset + limit],
            total=len(effective),
            offset=offset,
            limit=limit,
        )

    def enqueue_track(
        self,
        subscription_id: UUID,
        video_id: str,
        *,
        replace_existing: bool,
    ) -> JobCreateResult | None:
        """Validate membership, durably enqueue, then publish catalog intent."""
        membership = self._tracks.get_subscription_track(subscription_id, video_id)
        if self._subscriptions.get(subscription_id) is None or membership is None:
            raise TrackMembershipNotFoundError()
        result = self._executor.create_track_job(
            subscription_id=subscription_id,
            video_id=video_id,
            replace_existing=replace_existing,
        )
        if result is None:
            return None
        available = self._usable_file(membership.output_path) is not None
        next_status = (
            "replacing" if result.job.replace_existing and available else "queued"
        )
        self._tracks.update_download_result(
            video_id,
            status=next_status,
            last_error=None,
        )
        return result

    def enqueue_catalog(self, subscription_id: UUID) -> JobCreateResult | None:
        """Durably enqueue one metadata-only subscription refresh."""
        subscription = self._subscriptions.get(subscription_id)
        if subscription is None:
            raise SubscriptionNotFoundError(subscription_id)
        return self._executor.create_catalog_job(subscription)

    def enqueue_all_catalog(self) -> list[Job]:
        """Queue enabled subscriptions through the serial catalog bootstrap."""
        return self._catalog_bootstrap.enqueue_all()

    def latest_quality(self) -> LatestQualityStatus | None:
        """Return the newest measurement whose persisted file is still usable."""
        measured = sorted(
            (
                track
                for track in self._tracks.list_tracks()
                if track.measured_at is not None
                and self._usable_file(track.output_path) is not None
            ),
            key=self._measurement_time,
            reverse=True,
        )
        if not measured:
            return None
        track = measured[0]
        assert track.measured_at is not None
        return LatestQualityStatus(
            video_id=track.video_id,
            title=track.title,
            artist=track.artist,
            codec=track.codec,
            bitrate_kbps=track.bitrate_kbps,
            sample_rate_hz=track.sample_rate_hz,
            channels=track.channels,
            measured_at=track.measured_at,
        )

    def _subscription_overview(
        self,
        subscription: Subscription,
        memberships: list[SubscriptionTrack],
        jobs: list[Job],
    ) -> SubscriptionOverview:
        effective = [self._effective_track(track) for track in memberships]
        counts = {
            "unknown": 0,
            "missing": 0,
            "queued": 0,
            "downloaded": 0,
            "failed": 0,
            "replacing": 0,
        }
        for track in effective:
            counts[track.download_status] += 1
        nonterminal = [job for job in jobs if not job.status.is_finished]
        current_job = next(
            (job for job in nonterminal if job.status in _RUNNING),
            nonterminal[0] if nonterminal else None,
        )
        last_completed = next(
            (job for job in reversed(jobs) if job.status is JobStatus.COMPLETED),
            None,
        )
        return SubscriptionOverview(
            id=subscription.id,
            type=subscription.type,
            url=subscription.url,
            name=subscription.name,
            enabled=subscription.enabled,
            max_items=subscription.max_items,
            thumbnail_url=subscription.thumbnail_url,
            created_at=subscription.created_at,
            last_synced_at=subscription.last_synced_at,
            catalog_counts=CatalogCountsResponse(total=len(effective), **counts),
            current_job=current_job,
            last_completed_job=last_completed,
        )

    def _effective_track(self, track: SubscriptionTrack) -> TrackItem:
        available = self._usable_file(track.output_path) is not None
        effective_status = track.download_status
        if effective_status == "downloaded" and not available:
            effective_status = "missing"
        elif effective_status == "missing" and available:
            effective_status = "downloaded"
        quality = available
        return TrackItem(
            position=track.position,
            video_id=track.video_id,
            title=track.title,
            artist=track.artist,
            album=track.album,
            album_artist=track.album_artist,
            year=track.year,
            duration_seconds=track.duration_seconds,
            thumbnail_url=track.thumbnail_url,
            download_status=cast(CatalogStatus, effective_status),
            available_locally=available,
            last_error=self._sanitize_error(track.last_error),
            codec=track.codec if quality else None,
            bitrate_kbps=track.bitrate_kbps if quality else None,
            sample_rate_hz=track.sample_rate_hz if quality else None,
            channels=track.channels if quality else None,
            measured_at=track.measured_at if quality else None,
            downloaded_at=track.downloaded_at if quality else None,
            updated_at=track.updated_at,
        )

    def _usable_file(self, value: str | None) -> Path | None:
        """Resolve one canonical relative path without following any symlink."""
        if (
            value is None
            or not value
            or value.strip() != value
            or "\x00" in value
            or "\\" in value
        ):
            return None
        posix = PurePosixPath(value)
        windows = PureWindowsPath(value)
        if (
            posix.is_absolute()
            or windows.is_absolute()
            or bool(windows.drive)
            or bool(windows.root)
            or posix.as_posix() != value
            or any(part in {"", ".", ".."} for part in posix.parts)
        ):
            return None
        try:
            base = self._base_path.resolve(strict=True)
            candidate = self._base_path
            for part in posix.parts:
                candidate = candidate / part
                if candidate.is_symlink():
                    return None
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(base)
            if not resolved.is_file():
                return None
        except (OSError, RuntimeError, ValueError):
            return None
        return resolved

    @staticmethod
    def _measurement_time(track: TrackRecord) -> datetime:
        """Return a non-null measurement key after the caller's filter."""
        assert track.measured_at is not None
        return track.measured_at

    @staticmethod
    def _sanitize_error(error: str | None) -> str | None:
        if error is None:
            return None
        normalized = " ".join(error.split())
        redacted = re.sub(
            r"(?i)\b(token|cookie|auth(?:orization)?)\s*(?:=|:)\s*"
            r"(?:bearer\s+)?[^\s,;]+",
            lambda match: f"{match.group(1)}=[redacted]",
            normalized,
        )
        return redacted[:_ERROR_LIMIT]
