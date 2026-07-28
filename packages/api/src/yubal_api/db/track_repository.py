"""Repository operations for the durable playlist track catalog."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import PurePosixPath, PureWindowsPath
from typing import Any
from uuid import UUID

from sqlalchemy import Engine
from sqlmodel import Session, col, func, select

from yubal_api.db.subscription import Subscription
from yubal_api.db.track import (
    CATALOG_DOWNLOAD_STATUSES,
    SubscriptionTrackRecord,
    TrackRecord,
    utc_now,
)


class _Unset:
    """Private marker that distinguishes an omitted result field from ``None``."""


_UNSET = _Unset()


def _as_utc(value: datetime | None) -> datetime | None:
    """Restore SQLite timestamps as aware UTC datetimes."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


@dataclass(frozen=True)
class CatalogTrack:
    """Metadata observed while extracting one ordered playlist entry.

    ``download_status`` is one of: unknown, missing, queued, downloaded, failed,
    or replacing.  ``output_path`` is a lexical library-relative path when set.
    """

    video_id: str
    position: int
    title: str
    artist: str
    album: str | None = None
    album_artist: str | None = None
    year: int | None = None
    duration_seconds: int | None = None
    thumbnail_url: str | None = None
    seen_at: datetime = field(default_factory=utc_now)
    download_status: str = "unknown"
    output_path: str | None = None
    last_error: str | None = None
    codec: str | None = None
    bitrate_kbps: float | None = None
    sample_rate_hz: int | None = None
    channels: int | None = None
    measured_at: datetime | None = None
    downloaded_at: datetime | None = None


@dataclass(frozen=True)
class TrackQuery:
    """Optional filters and pagination for a subscription's track list."""

    q: str | None = None
    status: str | None = None
    quality_below: float | None = None
    offset: int = 0
    limit: int = 100


@dataclass(frozen=True)
class SubscriptionTrack:
    """A membership row projected with canonical catalog metadata."""

    subscription_id: UUID
    position: int
    video_id: str
    seen_at: datetime
    title: str
    artist: str
    album: str | None
    album_artist: str | None
    year: int | None
    duration_seconds: int | None
    thumbnail_url: str | None
    output_path: str | None
    download_status: str
    last_error: str | None
    codec: str | None
    bitrate_kbps: float | None
    sample_rate_hz: int | None
    channels: int | None
    measured_at: datetime | None
    downloaded_at: datetime | None
    updated_at: datetime


@dataclass(frozen=True)
class TrackPage:
    """A bounded page of joined membership catalog records."""

    items: list[SubscriptionTrack]
    total: int
    offset: int
    limit: int


@dataclass(frozen=True)
class CatalogCounts:
    """Counts used by playlist and global catalog status summaries."""

    total: int
    downloaded: int
    failed: int
    unknown: int
    missing: int = 0
    queued: int = 0
    replacing: int = 0


class TrackRepository:
    """Transactional storage for canonical tracks and playlist membership."""

    def __init__(self, engine: Engine) -> None:
        """Initialize the repository with its database engine."""
        self._engine = engine

    def replace_membership(
        self, subscription_id: UUID, tracks: Sequence[CatalogTrack]
    ) -> None:
        """Atomically replace one subscription's ordered catalog membership."""
        self._validate_membership(tracks)
        with Session(self._engine) as session, session.begin():
            if session.get(Subscription, subscription_id) is None:
                raise KeyError(subscription_id)
            for track in tracks:
                self._upsert_track(session, track)
            # Detect invalid catalog rows before removing a durable membership.
            session.flush()
            existing = session.exec(
                select(SubscriptionTrackRecord).where(
                    col(SubscriptionTrackRecord.subscription_id) == subscription_id
                )
            ).all()
            for membership in existing:
                session.delete(membership)
            for track in tracks:
                session.add(
                    SubscriptionTrackRecord(
                        subscription_id=subscription_id,
                        position=track.position,
                        video_id=track.video_id,
                        seen_at=_as_utc(track.seen_at) or utc_now(),
                    )
                )

    def upsert_track(self, track: CatalogTrack) -> TrackRecord:
        """Create or refresh extraction metadata without erasing download facts."""
        self._validate_catalog_track(track)
        with Session(self._engine) as session, session.begin():
            record = self._upsert_track(session, track)
            session.flush()
            return self._detached_track(record)

    def update_download_result(
        self,
        video_id: str,
        *,
        status: str,
        output_path: str | None | _Unset = _UNSET,
        last_error: str | None | _Unset = _UNSET,
        codec: str | None | _Unset = _UNSET,
        bitrate_kbps: float | None | _Unset = _UNSET,
        sample_rate_hz: int | None | _Unset = _UNSET,
        channels: int | None | _Unset = _UNSET,
        measured_at: datetime | None | _Unset = _UNSET,
        downloaded_at: datetime | None | _Unset = _UNSET,
    ) -> TrackRecord:
        """Persist the observed result of one track download or audio probe."""
        self._validate_download_status(status)
        if not isinstance(output_path, _Unset):
            self._validate_library_relative_path(output_path)
        with Session(self._engine) as session, session.begin():
            record = session.get(TrackRecord, video_id)
            if record is None:
                raise KeyError(video_id)
            record.download_status = status
            if not isinstance(output_path, _Unset):
                record.output_path = output_path
            if not isinstance(last_error, _Unset):
                record.last_error = last_error
            if not isinstance(codec, _Unset):
                record.codec = codec
            if not isinstance(bitrate_kbps, _Unset):
                record.bitrate_kbps = bitrate_kbps
            if not isinstance(sample_rate_hz, _Unset):
                record.sample_rate_hz = sample_rate_hz
            if not isinstance(channels, _Unset):
                record.channels = channels
            if not isinstance(measured_at, _Unset):
                record.measured_at = _as_utc(measured_at)
            if not isinstance(downloaded_at, _Unset):
                record.downloaded_at = _as_utc(downloaded_at)
            record.updated_at = utc_now()
            session.flush()
            return self._detached_track(record)

    def get_track(self, video_id: str) -> TrackRecord | None:
        """Return one canonical track by source video ID."""
        with Session(self._engine) as session:
            record = session.get(TrackRecord, video_id)
            return self._detached_track(record) if record is not None else None

    def get_subscription_track(
        self, subscription_id: UUID, video_id: str
    ) -> SubscriptionTrack | None:
        """Return a canonical track only when it belongs to the subscription."""
        with Session(self._engine) as session:
            result = session.exec(
                select(SubscriptionTrackRecord, TrackRecord)
                .join(
                    TrackRecord,
                    col(SubscriptionTrackRecord.video_id) == col(TrackRecord.video_id),
                )
                .where(col(SubscriptionTrackRecord.subscription_id) == subscription_id)
                .where(col(SubscriptionTrackRecord.video_id) == video_id)
            ).first()
            return self._joined_track(*result) if result is not None else None

    def list_subscription_tracks(
        self, subscription_id: UUID, query: TrackQuery | None = None
    ) -> TrackPage:
        """List a subscription's catalog tracks in playlist order."""
        query = query or TrackQuery()
        if query.offset < 0:
            raise ValueError("offset must be non-negative")
        if query.limit < 1:
            raise ValueError("limit must be positive")
        statement = self._filtered_statement(subscription_id, query)
        count_statement = select(func.count()).select_from(statement.subquery())
        with Session(self._engine) as session:
            total = session.exec(count_statement).one()
            rows = session.exec(
                statement.order_by(col(SubscriptionTrackRecord.position))
                .offset(query.offset)
                .limit(query.limit)
            ).all()
            return TrackPage(
                items=[self._joined_track(*row) for row in rows],
                total=total,
                offset=query.offset,
                limit=query.limit,
            )

    def list_subscription_tracks_unbounded(
        self,
        subscription_id: UUID,
    ) -> list[SubscriptionTrack]:
        """Return every ordered membership when callers must inspect local state."""
        statement = self._filtered_statement(
            subscription_id,
            TrackQuery(),
        ).order_by(col(SubscriptionTrackRecord.position))
        with Session(self._engine) as session:
            return [self._joined_track(*row) for row in session.exec(statement).all()]

    def list_all_subscription_tracks(self) -> list[SubscriptionTrack]:
        """Return every ordered membership in one query for bulk overviews."""
        statement = (
            select(SubscriptionTrackRecord, TrackRecord)
            .join(
                TrackRecord,
                col(SubscriptionTrackRecord.video_id) == col(TrackRecord.video_id),
            )
            .order_by(
                col(SubscriptionTrackRecord.subscription_id),
                col(SubscriptionTrackRecord.position),
            )
        )
        with Session(self._engine) as session:
            return [self._joined_track(*row) for row in session.exec(statement).all()]

    def list_tracks(self) -> list[TrackRecord]:
        """Return detached canonical tracks for global measured-quality summaries."""
        with Session(self._engine) as session:
            records = session.exec(select(TrackRecord)).all()
            return [self._detached_track(record) for record in records]

    def list_measured_tracks_newest_first(
        self,
        *,
        offset: int = 0,
        limit: int = 100,
    ) -> list[TrackRecord]:
        """Return one bounded page of measured tracks in deterministic recency order."""
        if offset < 0:
            raise ValueError("offset must be non-negative")
        if limit < 1:
            raise ValueError("limit must be positive")
        statement = (
            select(TrackRecord)
            .where(col(TrackRecord.measured_at).is_not(None))
            .order_by(
                col(TrackRecord.measured_at).desc(),
                col(TrackRecord.video_id),
            )
            .offset(offset)
            .limit(limit)
        )
        with Session(self._engine) as session:
            return [
                self._detached_track(record) for record in session.exec(statement).all()
            ]

    def catalog_counts(self, subscription_id: UUID | None = None) -> CatalogCounts:
        """Count canonical tracks by their persisted download result state."""
        statement = select(TrackRecord)
        if subscription_id is not None:
            statement = statement.join(
                SubscriptionTrackRecord,
                col(SubscriptionTrackRecord.video_id) == col(TrackRecord.video_id),
            ).where(col(SubscriptionTrackRecord.subscription_id) == subscription_id)
        with Session(self._engine) as session:
            records = session.exec(statement).all()
        statuses = [record.download_status for record in records]
        return CatalogCounts(
            total=len(statuses),
            downloaded=sum(status == "downloaded" for status in statuses),
            failed=sum(status == "failed" for status in statuses),
            unknown=sum(status == "unknown" for status in statuses),
            missing=sum(status == "missing" for status in statuses),
            queued=sum(status == "queued" for status in statuses),
            replacing=sum(status == "replacing" for status in statuses),
        )

    def track_count(self) -> int:
        """Return the number of canonical video rows."""
        with Session(self._engine) as session:
            return session.exec(select(func.count()).select_from(TrackRecord)).one()

    def record_success(
        self,
        video_id: str,
        output_path: str,
        *,
        codec: str | None = None,
        bitrate_kbps: float | None = None,
        sample_rate_hz: int | None = None,
        channels: int | None = None,
        measured_at: datetime | None = None,
        downloaded_at: datetime | None = None,
    ) -> TrackRecord:
        """Compatibility helper for a successful download/probe result."""
        return self.update_download_result(
            video_id,
            status="downloaded",
            output_path=output_path,
            last_error=None,
            codec=codec,
            bitrate_kbps=bitrate_kbps,
            sample_rate_hz=sample_rate_hz,
            channels=channels,
            measured_at=measured_at,
            downloaded_at=downloaded_at or utc_now(),
        )

    def record_failure(self, video_id: str, error: str) -> TrackRecord:
        """Record a failed retry without discarding an earlier usable audio file."""
        with Session(self._engine) as session, session.begin():
            record = session.get(TrackRecord, video_id)
            if record is None:
                raise KeyError(video_id)
            record.download_status = "failed"
            record.last_error = error
            record.updated_at = utc_now()
            session.flush()
            return self._detached_track(record)

    @staticmethod
    def _validate_membership(tracks: Sequence[CatalogTrack]) -> None:
        positions = [track.position for track in tracks]
        if len(positions) != len(set(positions)):
            raise ValueError("duplicate position in subscription membership")
        for track in tracks:
            TrackRepository._validate_catalog_track(track)

    @staticmethod
    def _validate_catalog_track(track: CatalogTrack) -> None:
        TrackRepository._validate_download_status(track.download_status)
        TrackRepository._validate_library_relative_path(track.output_path)

    @staticmethod
    def _validate_download_status(status: str) -> None:
        if status not in CATALOG_DOWNLOAD_STATUSES:
            allowed = ", ".join(CATALOG_DOWNLOAD_STATUSES)
            raise ValueError(
                f"invalid download_status {status!r}; expected one of: {allowed}"
            )

    @staticmethod
    def _validate_library_relative_path(value: str | None) -> None:
        if value is None:
            return
        posix_path = PurePosixPath(value)
        windows_path = PureWindowsPath(value)
        components = (*posix_path.parts, *windows_path.parts)
        if (
            value in {"", "."}
            or posix_path.is_absolute()
            or windows_path.is_absolute()
            or bool(windows_path.root)
            or bool(windows_path.drive)
            or any(component in {".", ".."} for component in components)
        ):
            raise ValueError("output_path must be a non-empty library-relative path")

    @staticmethod
    def _normalize_track(record: TrackRecord) -> TrackRecord:
        for field_name in ("measured_at", "downloaded_at", "updated_at"):
            setattr(record, field_name, _as_utc(getattr(record, field_name)))
        return record

    @classmethod
    def _detached_track(cls, record: TrackRecord) -> TrackRecord:
        """Copy a row before the session commits and expires its ORM state."""
        cls._normalize_track(record)
        return TrackRecord.model_validate(record.model_dump())

    @staticmethod
    def _joined_track(
        membership: SubscriptionTrackRecord, record: TrackRecord
    ) -> SubscriptionTrack:
        return SubscriptionTrack(
            subscription_id=membership.subscription_id,
            position=membership.position,
            video_id=record.video_id,
            seen_at=_as_utc(membership.seen_at) or utc_now(),
            title=record.title,
            artist=record.artist,
            album=record.album,
            album_artist=record.album_artist,
            year=record.year,
            duration_seconds=record.duration_seconds,
            thumbnail_url=record.thumbnail_url,
            output_path=record.output_path,
            download_status=record.download_status,
            last_error=record.last_error,
            codec=record.codec,
            bitrate_kbps=record.bitrate_kbps,
            sample_rate_hz=record.sample_rate_hz,
            channels=record.channels,
            measured_at=_as_utc(record.measured_at),
            downloaded_at=_as_utc(record.downloaded_at),
            updated_at=_as_utc(record.updated_at) or utc_now(),
        )

    @staticmethod
    def _filtered_statement(subscription_id: UUID, query: TrackQuery) -> Any:
        statement = (
            select(SubscriptionTrackRecord, TrackRecord)
            .join(
                TrackRecord,
                col(SubscriptionTrackRecord.video_id) == col(TrackRecord.video_id),
            )
            .where(col(SubscriptionTrackRecord.subscription_id) == subscription_id)
        )
        if query.q:
            pattern = f"%{query.q.lower()}%"
            statement = statement.where(
                func.lower(TrackRecord.title).like(pattern)
                | func.lower(TrackRecord.artist).like(pattern)
                | func.lower(func.coalesce(TrackRecord.album, "")).like(pattern)
            )
        if query.status is not None:
            statement = statement.where(
                col(TrackRecord.download_status) == query.status
            )
        if query.quality_below is not None:
            statement = statement.where(
                col(TrackRecord.bitrate_kbps) < query.quality_below
            )
        return statement

    @staticmethod
    def _upsert_track(session: Session, track: CatalogTrack) -> TrackRecord:
        record = session.get(TrackRecord, track.video_id)
        if record is None:
            record = TrackRecord(
                video_id=track.video_id,
                title=track.title,
                artist=track.artist,
                album=track.album,
                album_artist=track.album_artist,
                year=track.year,
                duration_seconds=track.duration_seconds,
                thumbnail_url=track.thumbnail_url,
                output_path=track.output_path,
                download_status=track.download_status,
                last_error=track.last_error,
                codec=track.codec,
                bitrate_kbps=track.bitrate_kbps,
                sample_rate_hz=track.sample_rate_hz,
                channels=track.channels,
                measured_at=_as_utc(track.measured_at),
                downloaded_at=_as_utc(track.downloaded_at),
            )
            session.add(record)
            return record

        record.title = track.title
        record.artist = track.artist
        record.album = track.album
        record.album_artist = track.album_artist
        record.year = track.year
        record.duration_seconds = track.duration_seconds
        record.thumbnail_url = track.thumbnail_url
        record.updated_at = utc_now()
        return record
