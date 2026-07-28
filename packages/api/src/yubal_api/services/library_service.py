"""Browser-safe playlist-library projection and durable action service."""

import re
from collections import defaultdict
from datetime import datetime
from enum import StrEnum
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
from yubal_api.services.catalog_bootstrap import (
    CatalogBootstrap,
    CatalogBootstrapResult,
)
from yubal_api.services.job_executor import JobExecutor
from yubal_api.services.job_store import JobStore
from yubal_api.services.protocols import JobCreateResult

_RUNNING = {
    JobStatus.FETCHING_INFO,
    JobStatus.DOWNLOADING,
    JobStatus.IMPORTING,
}
_ERROR_INPUT_LIMIT = 4_096
_ERROR_SUMMARY_LIMIT = 80


class _ErrorSummary(StrEnum):
    """Fixed browser-visible categories for persisted diagnostic details."""

    AUTHENTICATION = "Authentication or authorization failed."
    RATE_LIMIT = "Request was rate limited."
    TIMEOUT = "Operation timed out."
    UNAVAILABLE = "Remote service or resource was unavailable."
    UNSUPPORTED_MEDIA = "Unsupported media."
    METADATA = "Metadata operation failed."
    PROBE = "Media probe or quality analysis failed."
    FILESYSTEM = "Filesystem or permission operation failed."
    CANCELLATION = "Operation was cancelled."
    NETWORK = "Network operation failed."
    GENERIC = "Operation failed."


_HTTP_STATUS_PATTERNS = (
    re.compile(
        r"\bhttp"
        r"(?:/\d(?:\.\d)?|[\s_-]*(?:error|response|status(?:[\s_-]*code)?))?"
        r"[\s:=-]*([1-5][0-9]{2})(?![0-9])",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(?:response[\s_-]*status|status(?:[\s_-]*code)?)"
        r"[\s:=-]*([1-5][0-9]{2})(?![0-9])",
        re.IGNORECASE,
    ),
    re.compile(
        r"(?<![0-9])([1-5][0-9]{2})(?![0-9])[\s_-]+"
        r"(?:unauthorized|forbidden|not[\s_-]+found|"
        r"too[\s_-]+many[\s_-]+requests|request[\s_-]+timeout|"
        r"bad[\s_-]+gateway|service[\s_-]+unavailable|"
        r"gateway[\s_-]+timeout)\b",
        re.IGNORECASE,
    ),
)
_STATUS_SUMMARIES = {
    401: _ErrorSummary.AUTHENTICATION,
    403: _ErrorSummary.AUTHENTICATION,
    407: _ErrorSummary.AUTHENTICATION,
    408: _ErrorSummary.TIMEOUT,
    404: _ErrorSummary.UNAVAILABLE,
    410: _ErrorSummary.UNAVAILABLE,
    429: _ErrorSummary.RATE_LIMIT,
    502: _ErrorSummary.UNAVAILABLE,
    503: _ErrorSummary.UNAVAILABLE,
    504: _ErrorSummary.TIMEOUT,
}
_CATEGORY_PATTERNS = (
    (
        _ErrorSummary.AUTHENTICATION,
        re.compile(
            r"(?<![a-z0-9])"
            r"(?:auth(?:entication|orization)?|unauthorized|forbidden|"
            r"credential|password|passwd|cookie|bearer|basic)"
            r"(?![a-z0-9])|"
            r"(?:api[_ -]?key|access[_ -]?token|client[_ -]?secret|"
            r"set[_ -]?cookie)"
        ),
    ),
    (
        _ErrorSummary.RATE_LIMIT,
        re.compile(
            r"rate[_ -]?limit(?:ed|ing)?|too[\s_-]+many[\s_-]+requests|"
            r"quota(?:[\s_-]+exceeded)?"
        ),
    ),
    (
        _ErrorSummary.TIMEOUT,
        re.compile(
            r"time[_ -]?out|timed[\s_-]+out|deadline[\s_-]+exceeded|"
            r"deadlineerror"
        ),
    ),
    (
        _ErrorSummary.CANCELLATION,
        re.compile(r"cancel(?:led|ed|lation)?|abort(?:ed|ing)?"),
    ),
    (
        _ErrorSummary.UNSUPPORTED_MEDIA,
        re.compile(r"unsupported|unrecognized[\s_-]+(?:media|codec|format)"),
    ),
    (
        _ErrorSummary.PROBE,
        re.compile(
            r"ffprobe|(?<![a-z0-9])probe(?![a-z0-9])|"
            r"quality[\s_-]+analysis|bitrate|sample[\s_-]+rate"
        ),
    ),
    (
        _ErrorSummary.METADATA,
        re.compile(
            r"metadata|id3|album[\s_-]+art|tag(?:ging|ger)?|"
            r"catalog[\s_-]+extract"
        ),
    ),
    (
        _ErrorSummary.FILESYSTEM,
        re.compile(
            r"file[\s_-]*system|permission(?:error|[\s_-]+denied)?|"
            r"filenotfounderror|file[\s_-]+not[\s_-]+found|"
            r"no[\s_-]+such[\s_-]+file|directory|read[\s_-]*only|"
            r"no[\s_-]+space[\s_-]+left|eacces|enospc|disk[\s_-]+full"
        ),
    ),
    (
        _ErrorSummary.UNAVAILABLE,
        re.compile(
            r"unavailable|not[\s_-]+found|no[\s_-]+longer[\s_-]+available|"
            r"temporarily[\s_-]+unavailable|resource[\s_-]+missing"
        ),
    ),
    (
        _ErrorSummary.NETWORK,
        re.compile(
            r"network|connection|dns|socket|ssl|tls|certificate|"
            r"host[\s_-]+unreachable|connectionreseterror"
        ),
    ),
)


def _extract_http_status(error: str) -> int | None:
    """Return the first syntax-qualified HTTP status from bounded text."""
    first: tuple[int, int] | None = None
    for pattern in _HTTP_STATUS_PATTERNS:
        match = pattern.search(error)
        if match is None:
            continue
        status = int(match.group(1))
        if 100 <= status <= 599 and (first is None or match.start() < first[0]):
            first = (match.start(), status)
    return None if first is None else first[1]


def _classify_error(error: str, status: int | None) -> _ErrorSummary:
    """Choose one deterministic fixed category without retaining input text."""
    if status is not None and (summary := _STATUS_SUMMARIES.get(status)) is not None:
        return summary
    normalized = error.casefold()
    for summary, pattern in _CATEGORY_PATTERNS:
        if pattern.search(normalized) is not None:
            return summary
    return _ErrorSummary.GENERIC


def _format_error_summary(
    summary: _ErrorSummary,
    status: int | None,
) -> str:
    """Render only an enum literal and an already validated HTTP status."""
    visible = summary.value if status is None else f"{summary.value} (HTTP {status:d})"
    if len(visible) > _ERROR_SUMMARY_LIMIT:
        return _ErrorSummary.GENERIC.value
    return visible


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
        memberships = self._tracks.list_subscription_tracks_unbounded(subscription_id)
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
            for track in self._tracks.list_subscription_tracks_unbounded(
                subscription_id
            )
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

    def enqueue_all_catalog(self) -> CatalogBootstrapResult:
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
        bounded = error[:_ERROR_INPUT_LIMIT]
        status = _extract_http_status(bounded)
        summary = _classify_error(bounded, status)
        return _format_error_summary(summary, status)
