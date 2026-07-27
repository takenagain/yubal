"""Durable, thread-safe FIFO queue for background download jobs."""

import logging
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import TypeVar
from uuid import UUID

from yubal import AudioCodec, PhaseStats

from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import ContentInfo, Job
from yubal_api.domain.types import Clock, IdGenerator
from yubal_api.services.job_event_bus import JobEventBus
from yubal_api.services.protocols import JobCreateResult, JobStoreRepository

logger = logging.getLogger(__name__)

Result = TypeVar("Result")


class PersistenceError(RuntimeError):
    """A durable queue mutation could not be committed to its repository."""


class JobStore:
    """Database-authoritative job queue with serial FIFO semantics.

    The repository is the durability boundary.  Every job mutation commits before
    the synchronized in-memory view changes or an SSE event is emitted.  The
    in-memory ordered dictionary only exists to preserve object identity for
    callers and to avoid a database round-trip for reads.
    """

    MAX_JOBS = 200

    def __init__(
        self,
        clock: Clock,
        id_generator: IdGenerator,
        event_bus: JobEventBus,
        repository: JobStoreRepository,
    ) -> None:
        """Initialize the store from the durable FIFO queue."""
        self._clock = clock
        self._id_generator = id_generator
        self._event_bus = event_bus
        self._repository = repository
        self._jobs: OrderedDict[str, Job] = OrderedDict(
            (job.id, job) for job in self._repository.list_ordered()
        )
        self._lock = threading.Lock()
        self._active_job_id: str | None = None

    # ------------------------------------------------------------------
    # Public API: job lifecycle
    # ------------------------------------------------------------------

    def create(
        self,
        url: str,
        audio_format: AudioCodec = AudioCodec.OPUS,
        max_items: int | None = None,
        source: JobSource = JobSource.MANUAL,
        subscription_id: UUID | None = None,
        no_cache: bool = False,
        mode: JobMode = JobMode.DOWNLOAD,
        track_video_id: str | None = None,
        replace_existing: bool = False,
    ) -> JobCreateResult | None:
        """Durably append a job, or return an existing subscription job.

        The returned boolean only claims the in-process active slot.  Callers
        start work after this method returns, so a failed commit can never launch
        a memory-only job.
        """
        with self._locked():
            candidate = Job(
                id=self._id_generator(),
                url=url,
                audio_format=audio_format,
                max_items=max_items,
                no_cache=no_cache,
                subscription_id=subscription_id,
                source=source,
                mode=mode,
                track_video_id=track_video_id,
                replace_existing=replace_existing,
            )
            persisted = self._persist(
                "create job",
                lambda: self._repository.create_or_reuse(
                    candidate,
                    max_jobs=self.MAX_JOBS,
                    protected_job_id=self._active_job_id,
                ),
            )
            if persisted is None:
                return None
            job, created, pruned_job_ids = persisted
            if not created:
                current = self._jobs.get(job.id)
                intent_changed = current is not None and (
                    current.mode is not job.mode
                    or current.no_cache != job.no_cache
                    or current.replace_existing != job.replace_existing
                )
                if current is not None:
                    self._copy_persisted_state(current, job)
                    job = current
                self._jobs[job.id] = job
                if intent_changed:
                    self._event_bus.emit_updated(job)
                return JobCreateResult(job, should_start=False, deduplicated=True)

            should_start = self._active_job_id is None
            for pruned_job_id in pruned_job_ids:
                self._remove(pruned_job_id)
            self._jobs[job.id] = job
            if should_start:
                self._active_job_id = job.id

            self._event_bus.emit_created(job)
            return JobCreateResult(job, should_start=should_start)

    def get(self, job_id: str) -> Job | None:
        """Get a job from the synchronized in-memory view."""
        with self._locked():
            return self._jobs.get(job_id)

    def get_all(self) -> list[Job]:
        """Get all jobs in durable FIFO order."""
        with self._locked():
            return list(self._jobs.values())

    def recover(self) -> list[Job]:
        """Normalize interrupted persisted work and restore the FIFO view."""
        with self._locked():
            recovered = self._persist(
                "recover interrupted jobs", self._repository.recover_interrupted
            )
            self._jobs = OrderedDict((job.id, job) for job in recovered)
            self._active_job_id = None
            return list(self._jobs.values())

    def find_nonterminal_subscription(self, subscription_id: UUID) -> Job | None:
        """Return the durable pending or active job for a subscription."""
        with self._locked():
            job = self._persist(
                "find existing subscription job",
                lambda: self._repository.find_nonterminal_subscription(subscription_id),
            )
            if job is not None:
                self._jobs[job.id] = job
            return job

    def delete(self, job_id: str) -> bool:
        """Delete a terminal job after the durable deletion succeeds."""
        with self._locked():
            if not (job := self._jobs.get(job_id)) or not job.status.is_finished:
                return False
            if job_id == self._active_job_id:
                return False

            if not self._persist("delete job", lambda: self._repository.delete(job_id)):
                return False

            self._remove(job_id)
            self._event_bus.emit_deleted(job_id)
            logger.debug("Job removed: %s", job_id[:8])
            return True

    def clear_finished(self) -> int:
        """Durably remove all terminal jobs, then emit one cleared event."""
        with self._locked():
            finished_ids = self._persist(
                "clear finished jobs",
                lambda: self._repository.delete_finished(
                    protected_job_id=self._active_job_id
                ),
            )
            for job_id in finished_ids:
                self._remove(job_id)
            count = len(finished_ids)
            if count:
                self._event_bus.emit_cleared(count)
            return count

    # ------------------------------------------------------------------
    # Public API: state transitions
    # ------------------------------------------------------------------

    def transition(
        self,
        job_id: str,
        status: JobStatus,
        *,
        progress: float | None = None,
        content_info: ContentInfo | None = None,
        download_stats: PhaseStats | None = None,
        started_at: datetime | None = None,
    ) -> Job | None:
        """Commit a state transition before updating memory or publishing SSE."""
        with self._locked():
            if not (current := self._jobs.get(job_id)):
                return None
            if current.status.is_finished:
                return current

            updated = current.model_copy(deep=True)
            self._apply_updates(
                updated,
                status=status,
                progress=progress,
                content_info=content_info,
                download_stats=download_stats,
                started_at=started_at,
            )
            job = self._persist(
                "transition job", lambda: self._repository.save(updated)
            )
            self._copy_persisted_state(current, job)
            self._jobs[current.id] = current
            self._event_bus.emit_updated(current)
            return current

    def cancel(self, job_id: str) -> bool:
        """Durably mark a job cancelled without releasing the worker slot."""
        with self._locked():
            if not (current := self._jobs.get(job_id)) or current.status.is_finished:
                return False

            updated = current.model_copy(deep=True)
            self._apply_updates(updated, status=JobStatus.CANCELLED)
            job = self._persist("cancel job", lambda: self._repository.save(updated))
            self._copy_persisted_state(current, job)
            self._jobs[current.id] = current
            self._event_bus.emit_updated(current)
            return True

    # ------------------------------------------------------------------
    # Public API: serial queue management
    # ------------------------------------------------------------------

    def pop_next_pending(self) -> Job | None:
        """Claim the oldest pending job only while no worker is active."""
        with self._locked():
            if self._active_job_id is not None:
                return None
            for job in self._jobs.values():
                if job.status == JobStatus.PENDING:
                    self._active_job_id = job.id
                    return job
            return None

    def release_active(self, job_id: str) -> bool:
        """Release the in-process worker slot after executor cleanup."""
        with self._locked():
            if self._active_job_id == job_id:
                self._active_job_id = None
                return True

            active_display = self._active_job_id[:8] if self._active_job_id else "None"
            logger.warning(
                "Attempted to release job %s but active job is %s",
                job_id[:8],
                active_display,
            )
            return False

    # ------------------------------------------------------------------
    # Private helpers (lock required)
    # ------------------------------------------------------------------

    @contextmanager
    def _locked(self) -> Iterator[None]:
        with self._lock:
            yield

    def _persist(self, operation: str, action: Callable[[], Result]) -> Result:
        """Map repository failures without allowing memory/event drift."""
        try:
            return action()
        except PersistenceError:
            raise
        except Exception as exc:
            raise PersistenceError(f"Could not {operation}") from exc

    def _remove(self, job_id: str) -> bool:
        try:
            del self._jobs[job_id]
            return True
        except KeyError:
            return False

    @staticmethod
    def _copy_persisted_state(target: Job, source: Job) -> None:
        """Apply a committed job snapshot without replacing caller references."""
        for field_name in Job.model_fields:
            setattr(target, field_name, getattr(source, field_name))

    def _apply_updates(
        self,
        job: Job,
        *,
        status: JobStatus | None = None,
        progress: float | None = None,
        content_info: ContentInfo | None = None,
        download_stats: PhaseStats | None = None,
        started_at: datetime | None = None,
        completed_at: datetime | None = None,
    ) -> None:
        if status is not None:
            job.status = status
        if progress is not None:
            job.progress = progress
        if content_info is not None:
            job.content_info = content_info
        if download_stats is not None:
            job.download_stats = download_stats
        if started_at is not None:
            job.started_at = started_at
        if completed_at is not None:
            job.completed_at = completed_at
        if job.status.is_finished:
            job.completed_at = job.completed_at or self._clock()
