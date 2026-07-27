"""End-to-end durable queue recovery across a fresh app lifecycle."""

from collections.abc import Callable
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import SQLModel
from yubal_api.db import create_db_engine
from yubal_api.domain.enums import JobStatus


# TestClient uses an in-process asyncio socketpair; this test opens no external socket.
@pytest.mark.enable_socket
def test_process_restart_restores_fifo_and_skips_cancelled(
    tmp_path: Path, create_test_app: Callable[[Path], FastAPI]
) -> None:
    """A new process claims only the oldest recoverable durable job."""
    database_path = tmp_path / "yubal.db"
    engine = create_db_engine(database_path)
    SQLModel.metadata.create_all(engine)
    engine.dispose()

    first_app = create_test_app(database_path)
    with TestClient(first_app):
        first_services = first_app.state.services
        active = first_services.job_executor.create_and_start_job(
            "https://music.youtube.com/playlist?list=active"
        )
        pending = first_services.job_executor.create_and_start_job(
            "https://music.youtube.com/playlist?list=pending"
        )
        cancelled = first_services.job_executor.create_and_start_job(
            "https://music.youtube.com/playlist?list=cancelled"
        )
        completed = first_services.job_executor.create_and_start_job(
            "https://music.youtube.com/playlist?list=completed"
        )

        assert active is not None
        assert pending is not None
        assert cancelled is not None
        assert completed is not None
        assert (
            first_services.job_store.transition(
                active.job.id, JobStatus.DOWNLOADING, progress=42.0
            )
            is not None
        )
        assert first_services.job_store.cancel(cancelled.job.id) is True
        assert (
            first_services.job_store.transition(completed.job.id, JobStatus.COMPLETED)
            is not None
        )
    assert first_services.job_executor.drain_calls == 1

    restarted_app = create_test_app(database_path)
    with TestClient(restarted_app) as client:
        response = client.get("/api/jobs")

        assert response.status_code == 200
        snapshot = response.json()["jobs"]
        assert [job["id"] for job in snapshot] == [
            active.job.id,
            pending.job.id,
            cancelled.job.id,
            completed.job.id,
        ]
        assert [job["status"] for job in snapshot] == [
            "pending",
            "pending",
            "cancelled",
            "completed",
        ]
        assert restarted_app.state.services.job_executor.started_job_ids == [
            active.job.id
        ]
        assert (
            restarted_app.state.services.job_store.transition(
                active.job.id, JobStatus.COMPLETED
            )
            is not None
        )
        assert restarted_app.state.services.job_store.release_active(active.job.id)

        next_job = restarted_app.state.services.job_executor.resume_pending_jobs()
        assert next_job is not None
        assert next_job.id == pending.job.id
        assert restarted_app.state.services.job_executor.started_job_ids == [
            active.job.id,
            pending.job.id,
        ]

        assert (
            restarted_app.state.services.job_store.transition(
                pending.job.id, JobStatus.COMPLETED
            )
            is not None
        )
        assert restarted_app.state.services.job_store.release_active(pending.job.id)
        assert restarted_app.state.services.job_executor.resume_pending_jobs() is None
    assert restarted_app.state.services.job_executor.drain_calls == 1
