"""Service protocols for dependency injection."""

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol
from uuid import UUID

from yubal import AudioCodec, PhaseStats

from yubal_api.db.subscription import Subscription, SubscriptionFields, SubscriptionType
from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import ContentInfo, Job


@dataclass(frozen=True)
class JobCreateResult:
    """Atomic outcome of appending or reusing a durable job."""

    job: Job
    should_start: bool
    deduplicated: bool = False


class JobStoreRepository(Protocol):
    """Persistence boundary used by the durable in-process job queue."""

    def create(self, job: Job) -> Job: ...

    def create_or_reuse(
        self,
        job: Job,
        *,
        max_jobs: int,
        protected_job_id: str | None,
    ) -> tuple[Job, bool, list[str]] | None: ...

    def get(self, job_id: str) -> Job | None: ...

    def list_ordered(self) -> list[Job]: ...

    def save(self, job: Job) -> Job: ...

    def delete(self, job_id: str) -> bool: ...

    def delete_finished(self, *, protected_job_id: str | None = None) -> list[str]: ...

    def recover_interrupted(self) -> list[Job]: ...

    def find_nonterminal_subscription(self, subscription_id: UUID) -> Job | None: ...


class JobExecutionStore(Protocol):
    """Narrow interface for job execution operations.

    This protocol defines the minimal interface that JobExecutor needs,
    following the Interface Segregation Principle.

    All methods are synchronous as they only operate on in-memory data.
    """

    def create(
        self,
        url: str,
        audio_format: AudioCodec,
        max_items: int | None = None,
        source: JobSource = JobSource.MANUAL,
        subscription_id: UUID | None = None,
        no_cache: bool = False,
        mode: JobMode = JobMode.DOWNLOAD,
        track_video_id: str | None = None,
        replace_existing: bool = False,
    ) -> JobCreateResult | None:
        """Create a new job.

        Returns:
            Durable creation outcome or None if queue is full.
        """
        ...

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
        """Update job status atomically."""
        ...

    def get(self, job_id: str) -> Job | None:
        """Return the current durable-backed in-memory job state."""
        ...

    def pop_next_pending(self) -> Job | None:
        """Get and activate the next pending job."""
        ...

    def release_active(self, job_id: str) -> bool:
        """Release the active job slot after execution ends.

        Returns:
            True if released, False if job was not the active job.
        """
        ...


class SubscriptionRepository(Protocol):
    """Narrow interface for subscription data access."""

    def list(
        self,
        *,
        enabled: bool | None = None,
        type: SubscriptionType | None = None,
    ) -> list[Subscription]: ...

    def get(self, id: UUID) -> Subscription | None: ...

    def get_by_url(self, url: str) -> Subscription | None: ...

    def create(self, subscription: Subscription) -> Subscription: ...

    def update(self, id: UUID, fields: SubscriptionFields) -> Subscription | None: ...

    def delete(self, id: UUID) -> bool: ...

    def count(
        self,
        *,
        enabled: bool | None = None,
        type: SubscriptionType | None = None,
    ) -> int: ...
