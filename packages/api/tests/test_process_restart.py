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
def test_process_restart_restores_fifo_and_skips_terminal_jobs(
    tmp_path: Path, create_test_app: Callable[[Path], FastAPI]
) -> None:
    """A new process claims only the oldest recoverable durable job."""
    database_path = tmp_path / "yubal.db"
    engine = create_db_engine(database_path)
    SQLModel.metadata.create_all(engine)
    engine.dispose()

    first_app = create_test_app(database_path)
    with TestClient(first_app) as client:
        first_services = first_app.state.services

        def create_job(name: str) -> str:
            response = client.post(
                "/api/jobs",
                json={"url": f"https://music.youtube.com/playlist?list={name}"},
            )

            assert response.status_code == 201
            payload = response.json()
            assert payload["message"] == "Job created"
            assert payload["deduplicated"] is False
            assert isinstance(payload["id"], str)
            return payload["id"]

        active_id = create_job("active")
        pending_id = create_job("pending")
        cancelled_id = create_job("cancelled")
        completed_id = create_job("completed")
        failed_id = create_job("failed")

        assert (
            first_services.job_store.transition(
                active_id, JobStatus.DOWNLOADING, progress=42.0
            )
            is not None
        )
        cancelled = client.post(f"/api/jobs/{cancelled_id}/cancel")
        assert cancelled.status_code == 200
        assert cancelled.json() == {"message": "Job cancelled"}
        assert (
            first_services.job_store.transition(completed_id, JobStatus.COMPLETED)
            is not None
        )
        assert (
            first_services.job_store.transition(failed_id, JobStatus.FAILED) is not None
        )
        assert first_services.job_executor.started_job_ids == [active_id]
    assert first_services.job_executor.drain_calls == 1

    restarted_app = create_test_app(database_path)
    with TestClient(restarted_app) as client:
        response = client.get("/api/jobs")

        assert response.status_code == 200
        snapshot = response.json()["jobs"]
        assert [job["id"] for job in snapshot] == [
            active_id,
            pending_id,
            cancelled_id,
            completed_id,
            failed_id,
        ]
        assert [job["status"] for job in snapshot] == [
            "pending",
            "pending",
            "cancelled",
            "completed",
            "failed",
        ]
        assert restarted_app.state.services.job_executor.started_job_ids == [active_id]
        assert (
            restarted_app.state.services.job_store.transition(
                active_id, JobStatus.COMPLETED
            )
            is not None
        )
        assert restarted_app.state.services.job_store.release_active(active_id)

        next_job = restarted_app.state.services.job_executor.resume_pending_jobs()
        assert next_job is not None
        assert next_job.id == pending_id
        assert restarted_app.state.services.job_executor.started_job_ids == [
            active_id,
            pending_id,
        ]

        assert (
            restarted_app.state.services.job_store.transition(
                pending_id, JobStatus.COMPLETED
            )
            is not None
        )
        assert restarted_app.state.services.job_store.release_active(pending_id)
        assert restarted_app.state.services.job_executor.resume_pending_jobs() is None
    assert restarted_app.state.services.job_executor.drain_calls == 1
