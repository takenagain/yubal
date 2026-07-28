"""Tests for serial, durable metadata-only catalog bootstrapping."""

from datetime import UTC, datetime
from uuid import UUID

import pytest
from yubal import AudioCodec
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import Job
from yubal_api.services.catalog_bootstrap import (
    CatalogBootstrap,
    CatalogBootstrapCapacityError,
)
from yubal_api.services.protocols import JobCreateResult


def subscription(
    number: int,
    *,
    enabled: bool = True,
    max_items: int | None = None,
) -> Subscription:
    """Build a stable subscription without touching the database."""
    return Subscription(
        id=UUID(int=number),
        type=SubscriptionType.PLAYLIST,
        url=f"https://music.youtube.com/playlist?list={number}",
        name=f"Playlist {number}",
        enabled=enabled,
        max_items=max_items,
        created_at=datetime(2026, 7, 27, tzinfo=UTC),
    )


class RecordingExecutor:
    """Executor boundary that makes bootstrap enqueue intent observable."""

    def __init__(self, *, full_after: int | None = None) -> None:
        self._full_after = full_after
        self.subscriptions: list[Subscription] = []

    def create_catalog_job(self, subscription: Subscription) -> JobCreateResult | None:
        if self._full_after is not None and len(self.subscriptions) >= self._full_after:
            return None
        self.subscriptions.append(subscription)
        job = Job(
            id=f"catalog-{subscription.id.int}",
            url=subscription.url,
            audio_format=AudioCodec.OPUS,
            max_items=subscription.max_items,
            source=JobSource.MANUAL,
            subscription_id=subscription.id,
            mode=JobMode.CATALOG,
            status=JobStatus.PENDING,
        )
        return JobCreateResult(job, should_start=len(self.subscriptions) == 1)


class RepositoryDouble:
    """Subscription boundary exposing its deliberate repository order."""

    def __init__(self, items: list[Subscription]) -> None:
        self.items = items
        self.calls: list[bool | None] = []

    def list(self, *, enabled: bool) -> list[Subscription]:
        self.calls.append(enabled)
        return [item for item in self.items if item.enabled is enabled]


def test_bootstrap_queues_enabled_subscriptions_in_repository_order() -> None:
    """A bootstrap uses the persistent repository's one deterministic ordering."""
    subscriptions = [
        subscription(3),
        subscription(2, enabled=False),
        subscription(1),
    ]
    repository = RepositoryDouble(subscriptions)
    executor = RecordingExecutor()

    result = CatalogBootstrap(repository, executor).enqueue_all()

    assert repository.calls == [True]
    assert [job.subscription_id for job in result.jobs] == [
        UUID(int=3),
        UUID(int=1),
    ]
    assert result.deduplicated is False
    assert all(job.mode is JobMode.CATALOG for job in result.jobs)
    assert [item.id for item in executor.subscriptions] == [UUID(int=3), UUID(int=1)]


def test_bootstrap_raises_capacity_error_with_already_enqueued_jobs() -> None:
    """A full durable queue is explicit so an API can return a truthful 409."""
    executor = RecordingExecutor(full_after=1)
    bootstrap = CatalogBootstrap(
        RepositoryDouble([subscription(1), subscription(2)]),
        executor,
    )

    with pytest.raises(CatalogBootstrapCapacityError) as raised:
        bootstrap.enqueue_all()

    assert [job.id for job in raised.value.enqueued_jobs] == ["catalog-1"]
    assert raised.value.subscription_id == UUID(int=2)


def test_bootstrap_retry_reuses_the_existing_catalog_job() -> None:
    """Retrying after a capacity response leaves serial queue deduplication intact."""
    existing = Job(
        id="existing",
        url="https://music.youtube.com/playlist?list=1",
        audio_format=AudioCodec.OPUS,
        subscription_id=UUID(int=1),
        source=JobSource.MANUAL,
        mode=JobMode.CATALOG,
    )

    class DeduplicatingExecutor(RecordingExecutor):
        def create_catalog_job(
            self, subscription: Subscription
        ) -> JobCreateResult | None:
            self.subscriptions.append(subscription)
            return JobCreateResult(existing, should_start=False, deduplicated=True)

    result = CatalogBootstrap(
        RepositoryDouble([subscription(1)]), DeduplicatingExecutor()
    ).enqueue_all()

    assert result.jobs == [existing]
    assert result.deduplicated is True
