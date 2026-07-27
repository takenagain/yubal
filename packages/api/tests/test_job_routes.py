"""Route contracts for durable job recovery and deduplication."""

from dataclasses import dataclass
from types import SimpleNamespace
from uuid import UUID

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from yubal_api.api.routes import jobs, subscriptions
from yubal_api.domain.enums import JobSource, JobStatus
from yubal_api.domain.job import Job

pytestmark = pytest.mark.enable_socket


@dataclass
class EnqueuedJob:
    """A job creation result returned by the executor test boundary."""

    job: Job
    deduplicated: bool = False


@dataclass
class SubscriptionSync:
    """A subscription sync result returned by the scheduler test boundary."""

    job_ids: list[str]
    deduplicated: bool = False


class RestoredJobStore:
    """Expose the durable snapshot that was restored before the API starts."""

    def __init__(self) -> None:
        self._jobs = [
            Job(
                id="active",
                url="https://music.youtube.com/playlist?list=active",
                status=JobStatus.FETCHING_INFO,
            ),
            Job(
                id="next",
                url="https://music.youtube.com/playlist?list=next",
                status=JobStatus.PENDING,
            ),
        ]

    def get_all(self) -> list[Job]:
        return self._jobs


class DeduplicatingExecutor:
    """Return a new manual enqueue result for the route boundary."""

    def create_and_start_job(
        self,
        url: str,
        max_items: int | None = None,
        *,
        no_cache: bool = False,
    ) -> EnqueuedJob:
        return EnqueuedJob(
            Job(
                id="manual-1",
                url=url,
                max_items=max_items,
                no_cache=no_cache,
                source=JobSource.MANUAL,
            )
        )


class DeduplicatingScheduler:
    """Return the scheduler's atomically derived subscription enqueue result."""

    def __init__(self) -> None:
        self._job_id: str | None = None

    def sync_subscription(
        self, subscription_id: UUID, *, no_cache: bool = False
    ) -> SubscriptionSync:
        del no_cache
        if self._job_id is not None:
            return SubscriptionSync([self._job_id], deduplicated=True)
        self._job_id = f"subscription-{subscription_id}"
        return SubscriptionSync([self._job_id])

    def sync_all(self, *, no_cache: bool = False) -> SubscriptionSync:
        del no_cache
        return SubscriptionSync([])


class ExistingSubscriptionService:
    """Only the subscription existence check is relevant to this route test."""

    def get(self, subscription_id: UUID) -> object:
        return object()


@pytest.fixture
def api_app() -> FastAPI:
    """Build the job and subscription API against controlled durable boundaries."""
    app = FastAPI()
    app.include_router(jobs.router, prefix="/api")
    app.include_router(subscriptions.router, prefix="/api")
    app.state.services = SimpleNamespace(
        job_store=RestoredJobStore(),
        job_executor=DeduplicatingExecutor(),
        scheduler=DeduplicatingScheduler(),
        subscription_service=ExistingSubscriptionService(),
    )
    return app


@pytest.mark.asyncio
async def test_jobs_snapshot_contains_restored_jobs(api_app: FastAPI) -> None:
    """GET /jobs must expose durable FIFO work restored before API startup."""
    async with AsyncClient(
        transport=ASGITransport(app=api_app), base_url="http://test"
    ) as client:
        response = await client.get("/api/jobs")

    assert response.status_code == 200
    assert [job["id"] for job in response.json()["jobs"]] == ["active", "next"]


@pytest.mark.asyncio
async def test_job_create_returns_not_deduplicated_for_a_new_manual_job(
    api_app: FastAPI,
) -> None:
    """A new manual job keeps the compatible false deduplication default."""
    payload = {"url": "https://music.youtube.com/playlist?list=manual"}

    async with AsyncClient(
        transport=ASGITransport(app=api_app), base_url="http://test"
    ) as client:
        first = await client.post("/api/jobs", json=payload)

    assert first.status_code == 201
    assert first.json() == {
        "id": "manual-1",
        "message": "Job created",
        "deduplicated": False,
    }


@pytest.mark.asyncio
async def test_repeat_subscription_sync_returns_existing_job_and_deduplication(
    api_app: FastAPI,
) -> None:
    """Repeated subscription sync must preserve the reused durable job ID."""
    subscription_id = "00000000-0000-0000-0000-000000000001"

    async with AsyncClient(
        transport=ASGITransport(app=api_app), base_url="http://test"
    ) as client:
        first = await client.post(f"/api/subscriptions/{subscription_id}/sync")
        second = await client.post(f"/api/subscriptions/{subscription_id}/sync")

    assert first.status_code == 200
    assert first.json()["deduplicated"] is False
    assert second.status_code == 200
    assert second.json()["job_ids"] == first.json()["job_ids"]
    assert second.json()["deduplicated"] is True
