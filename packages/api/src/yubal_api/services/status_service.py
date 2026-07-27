"""Watcher-equivalent, path-free backup status snapshots."""

import json
import math
import stat
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.domain.enums import JobStatus
from yubal_api.domain.job import Job
from yubal_api.schemas.logs import LogEntry
from yubal_api.schemas.status import (
    BackupStatusResponse,
    BatchStatus,
    CurrentJobStatus,
    CurrentTrackStatus,
    QualityGuardStatus,
    QueuedJobStatus,
)
from yubal_api.services.cookie_file_service import CookieFileService
from yubal_api.services.job_store import JobStore
from yubal_api.services.library_service import LibraryService
from yubal_api.services.log_buffer import LogBuffer

_FINISHED = {
    JobStatus.COMPLETED,
    JobStatus.FAILED,
    JobStatus.CANCELLED,
}
_RUNNING = {
    JobStatus.FETCHING_INFO,
    JobStatus.DOWNLOADING,
    JobStatus.IMPORTING,
}
_BATCH_GAP_SECONDS = 30
_MAX_GUARD_BYTES = 64 * 1024
_GUARD_STATES = {
    "starting",
    "armed",
    "waiting_for_api",
    "triggered",
    "stopped",
}


class StatusService:
    """Compose queue, catalog, logs, guard, and cookie metadata."""

    def __init__(
        self,
        jobs: JobStore,
        subscriptions: SubscriptionRepository,
        library: LibraryService,
        logs: LogBuffer,
        cookies: CookieFileService,
        guard_path: Path,
    ) -> None:
        self._jobs = jobs
        self._subscriptions = subscriptions
        self._library = library
        self._logs = logs
        self._cookies = cookies
        self._guard_path = guard_path

    def snapshot(self) -> BackupStatusResponse:
        """Return one defensive browser polling snapshot."""
        jobs = self._jobs.get_all()
        subscriptions = {
            item.id: item.name or item.url for item in self._subscriptions.list()
        }
        batch = self._current_batch(jobs)
        running = next((job for job in batch if job.status in _RUNNING), None)
        pending = [job for job in batch if job.status is JobStatus.PENDING]
        return BackupStatusResponse(
            batch=self._batch_status(batch),
            current_job=(
                self._current_job(running, subscriptions) if running else None
            ),
            current_track=self._current_track(running is not None),
            next_jobs=[
                QueuedJobStatus(
                    id=job.id,
                    subscription_id=job.subscription_id,
                    title=self._job_title(job, subscriptions),
                    max_items=job.max_items,
                )
                for job in pending[:3]
            ],
            latest_quality=self._library.latest_quality(),
            quality_guard=self._quality_guard(),
            cookies=self._cookies.status(),
        )

    @staticmethod
    def _current_batch(jobs: list[Job]) -> list[Job]:
        if not jobs:
            return []
        anchor = next(
            (index for index, job in enumerate(jobs) if job.status not in _FINISHED),
            len(jobs) - 1,
        )
        start = anchor
        while start > 0:
            newer = jobs[start].created_at
            older = jobs[start - 1].created_at
            if (newer - older).total_seconds() > _BATCH_GAP_SECONDS:
                break
            start -= 1
        return jobs[start:]

    @staticmethod
    def _batch_status(batch: list[Job]) -> BatchStatus:
        completed = sum(job.status is JobStatus.COMPLETED for job in batch)
        active = sum(job.status in _RUNNING for job in batch)
        pending = sum(job.status is JobStatus.PENDING for job in batch)
        failed = sum(job.status is JobStatus.FAILED for job in batch)
        cancelled = sum(job.status is JobStatus.CANCELLED for job in batch)
        processed = completed + failed + cancelled
        overall = (
            sum(
                100.0 if job.status in _FINISHED else float(job.progress)
                for job in batch
            )
            / len(batch)
            if batch
            else 0.0
        )
        return BatchStatus(
            job_ids=[job.id for job in batch],
            total=len(batch),
            completed=completed,
            active=active,
            pending=pending,
            failed=failed,
            cancelled=cancelled,
            processed=processed,
            capped=sum(job.max_items is not None for job in batch),
            overall_progress=overall,
        )

    def _current_job(
        self, job: Job, subscriptions: dict[UUID, str]
    ) -> CurrentJobStatus:
        return CurrentJobStatus(
            id=job.id,
            subscription_id=job.subscription_id,
            title=self._job_title(job, subscriptions),
            status=job.status.value,
            phase=job.status.value,
            progress=job.progress,
            max_items=job.max_items,
        )

    @staticmethod
    def _job_title(job: Job, subscriptions: dict[UUID, str]) -> str:
        if job.content_info is not None and job.content_info.title:
            return job.content_info.title
        if job.subscription_id is not None:
            title = subscriptions.get(job.subscription_id)
            if title:
                return title
        return job.url

    def _current_track(self, has_running_job: bool) -> CurrentTrackStatus | None:
        if not has_running_job:
            return None
        entries: list[LogEntry] = []
        for line in self._logs.get_lines():
            try:
                entries.append(LogEntry.model_validate_json(line))
            except Exception:
                continue
        last_header = max(
            (
                index
                for index, entry in enumerate(entries)
                if entry.entry_type == "header"
            ),
            default=-1,
        )
        for entry in reversed(entries[last_header + 1 :]):
            if (
                entry.entry_type == "progress"
                and entry.event_type == "track_download"
                and entry.current is not None
                and entry.total is not None
            ):
                return CurrentTrackStatus(
                    title=entry.track_title or entry.message,
                    artist=entry.track_artist or "",
                    current=entry.current,
                    total=entry.total,
                )
        return None

    def _quality_guard(self) -> QualityGuardStatus:
        try:
            file_stat = self._guard_path.lstat()
            if (
                not stat.S_ISREG(file_stat.st_mode)
                or stat.S_ISLNK(file_stat.st_mode)
                or file_stat.st_size > _MAX_GUARD_BYTES
            ):
                raise ValueError("guard status is unavailable")
            raw = self._guard_path.read_bytes()
            if len(raw) > _MAX_GUARD_BYTES:
                raise ValueError("guard status is unavailable")
            payload = json.loads(raw.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("guard status is unavailable")
            return self._parse_guard(payload)
        except (OSError, UnicodeError, json.JSONDecodeError, ValueError, TypeError):
            return QualityGuardStatus(state="unavailable")

    @classmethod
    def _parse_guard(cls, payload: dict[str, Any]) -> QualityGuardStatus:
        state = payload.get("state")
        if not isinstance(state, str) or state not in _GUARD_STATES:
            raise ValueError("invalid guard state")
        threshold = cls._positive_number(payload.get("threshold_kbps"))
        required = cls._positive_integer(payload.get("required_streak"))
        low = cls._nonnegative_integer(payload.get("low_streak"))
        if low > required:
            raise ValueError("invalid guard streak")
        measurement = payload.get("last_measurement")
        last_bitrate: float | None = None
        last_measured_at: datetime | None = None
        if measurement is not None:
            if not isinstance(measurement, dict):
                raise ValueError("invalid guard measurement")
            last_bitrate = cls._nonnegative_number(measurement.get("bitrate_kbps"))
            measured = measurement.get("measured_at")
            if measured is not None:
                if not isinstance(measured, str):
                    raise ValueError("invalid guard measurement time")
                last_measured_at = cls._datetime(measured)
        return QualityGuardStatus(
            state=state,
            threshold_kbps=threshold,
            required_streak=required,
            consecutive_low=low,
            last_bitrate_kbps=last_bitrate,
            last_measured_at=last_measured_at,
        )

    @staticmethod
    def _positive_number(value: Any) -> float:
        result = StatusService._number(value)
        if result <= 0:
            raise ValueError("number must be positive")
        return result

    @staticmethod
    def _nonnegative_number(value: Any) -> float:
        result = StatusService._number(value)
        if result < 0:
            raise ValueError("number must be non-negative")
        return result

    @staticmethod
    def _number(value: Any) -> float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("invalid numeric guard value")
        result = float(value)
        if not math.isfinite(result):
            raise ValueError("invalid numeric guard value")
        return result

    @staticmethod
    def _positive_integer(value: Any) -> int:
        result = StatusService._nonnegative_integer(value)
        if result == 0:
            raise ValueError("integer must be positive")
        return result

    @staticmethod
    def _nonnegative_integer(value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError("invalid integer guard value")
        return value

    @staticmethod
    def _datetime(value: str) -> datetime:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        return parsed.astimezone(UTC)
