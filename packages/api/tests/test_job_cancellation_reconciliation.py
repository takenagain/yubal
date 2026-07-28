"""Catalog reconciliation at the queued-job cancellation boundary."""

from typing import Any, cast

import pytest
from yubal import AudioCodec
from yubal_api.api.routes.jobs import cancel_job
from yubal_api.domain.job import Job


class QueuedTrackStore:
    """Minimal queued job boundary for direct route orchestration tests."""

    def __init__(self, job: Job) -> None:
        self.job = job
        self.cancelled: list[str] = []

    def get(self, job_id: str) -> Job | None:
        return self.job if self.job.id == job_id else None

    def cancel(self, job_id: str) -> bool:
        self.cancelled.append(job_id)
        return True


class CancellationExecutor:
    """Report a queued (not running) job and record catalog reconciliation."""

    def __init__(self) -> None:
        self.cancel_requests: list[str] = []
        self.reconciled: list[str] = []

    def cancel_job(self, job_id: str) -> bool:
        self.cancel_requests.append(job_id)
        return False

    def reconcile_cancelled_track(self, video_id: str) -> None:
        self.reconciled.append(video_id)


@pytest.mark.asyncio
@pytest.mark.enable_socket
async def test_queued_track_cancellation_reconciles_catalog_before_return() -> None:
    """A job cancelled before service dispatch cannot leave queued/replacing behind."""
    job = Job(
        id="queued-track",
        url="https://music.youtube.com/watch?v=video_1",
        audio_format=AudioCodec.OPUS,
        track_video_id="video_1",
    )
    store = QueuedTrackStore(job)
    executor = CancellationExecutor()

    response = await cancel_job(
        job.id,
        cast(Any, store),
        cast(Any, executor),
    )

    assert response.message == "Job cancelled"
    assert store.cancelled == [job.id]
    assert executor.cancel_requests == [job.id]
    assert executor.reconciled == ["video_1"]
