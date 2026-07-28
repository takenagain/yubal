"""Serial, durable enqueueing for a metadata-only catalog refresh."""

from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from yubal_api.db.subscription import Subscription
from yubal_api.domain.job import Job
from yubal_api.services.protocols import JobCreateResult


class EnabledSubscriptionReader(Protocol):
    """The repository query required by a serial catalog bootstrap."""

    def list(self, *, enabled: bool) -> list[Subscription]:
        """Return enabled subscriptions in the repository's stable order."""
        ...


class CatalogJobCreator(Protocol):
    """The narrow executor boundary required by catalog bootstrapping."""

    def create_catalog_job(self, subscription: Subscription) -> JobCreateResult | None:
        """Durably enqueue one subscription's catalog work."""
        ...


@dataclass(frozen=True)
class CatalogBootstrapCapacityError(RuntimeError):
    """The queue filled after some catalog jobs were safely persisted."""

    enqueued_jobs: list[Job]
    subscription_id: UUID

    def __str__(self) -> str:
        return "Job queue is full while enqueuing catalog subscriptions"


@dataclass(frozen=True, slots=True)
class CatalogBootstrapResult:
    """Jobs enqueued by one bootstrap and their aggregate reuse state."""

    jobs: list[Job]
    deduplicated: bool


class CatalogBootstrap:
    """Enqueue every enabled subscription in the repository's stable order."""

    def __init__(
        self,
        subscriptions: EnabledSubscriptionReader,
        executor: CatalogJobCreator,
    ) -> None:
        self._subscriptions = subscriptions
        self._executor = executor

    def enqueue_all(self) -> CatalogBootstrapResult:
        """Queue catalog jobs serially, surfacing partial queue capacity explicitly."""
        jobs: list[Job] = []
        deduplicated: list[bool] = []
        for subscription in self._subscriptions.list(enabled=True):
            created = self._executor.create_catalog_job(subscription)
            if created is None:
                raise CatalogBootstrapCapacityError(jobs, subscription.id)
            jobs.append(created.job)
            deduplicated.append(created.deduplicated)
        return CatalogBootstrapResult(
            jobs=jobs,
            deduplicated=bool(deduplicated) and all(deduplicated),
        )
