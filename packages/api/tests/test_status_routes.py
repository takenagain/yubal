"""Watcher-equivalent status snapshot and quality-guard contracts."""

import json
import os
from collections.abc import Callable, Generator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.engine import Engine
from sqlmodel import SQLModel
from yubal_api.db.engine import create_db_engine
from yubal_api.db.job_repository import JobRepository
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.db.track_repository import CatalogTrack, TrackRepository
from yubal_api.domain.enums import JobStatus
from yubal_api.domain.job import ContentInfo, Job
from yubal_api.schemas.logs import LogEntry
from yubal_api.settings import get_settings

pytestmark = pytest.mark.enable_socket


@dataclass
class StatusAPI:
    """An isolated status application with a deterministic durable FIFO."""

    client: TestClient
    app: FastAPI
    engine: Engine
    root: Path
    guard_path: Path
    subscription_id: UUID
    batch_job_ids: list[str]


def _job(
    job_id: str,
    subscription_id: UUID,
    created_at: datetime,
    *,
    status: JobStatus,
    progress: float = 0,
    max_items: int | None = None,
) -> Job:
    return Job(
        id=job_id,
        url=f"https://music.youtube.com/playlist?list={job_id}",
        subscription_id=subscription_id,
        status=status,
        progress=progress,
        max_items=max_items,
        created_at=created_at,
        completed_at=created_at if status.is_finished else None,
    )


def _valid_guard() -> dict[str, Any]:
    return {
        "state": "armed",
        "pid": 4321,
        "started_at": "2026-07-27T08:55:00+00:00",
        "armed_at": "2026-07-27T08:56:00+00:00",
        "threshold_kbps": 150.0,
        "required_streak": 5,
        "poll_seconds": 5,
        "cookie_mtime": "2026-07-27T03:00:00+00:00",
        "low_streak": 2,
        "last_authenticated_high_at": "2026-07-27T08:58:00+00:00",
        "last_measurement": {
            "measured_at": "2026-07-27T09:02:00+00:00",
            "path": "/mnt/media/music/private/track.opus",
            "container_path": "/music/private/track.opus",
            "bitrate_kbps": 142.25,
            "threshold_kbps": 150.0,
            "low": True,
        },
        "secret_future_field": "SID=must-not-leak",
    }


def _write_guard(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))


@pytest.fixture
def status_api(
    create_test_app: Callable[[Path], FastAPI],
    tmp_path: Path,
) -> Generator[StatusAPI, None, None]:
    """Create one old batch and one current batch around the exact 30s boundary."""
    settings = get_settings()
    database_path = tmp_path / "status.db"
    engine = create_db_engine(database_path)
    SQLModel.metadata.create_all(engine)

    subscription_id = UUID(int=201)
    SubscriptionRepository(engine).create(
        Subscription(
            id=subscription_id,
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=PLstatus",
            name="Status Fixture",
        )
    )
    track_repository = TrackRepository(engine)
    track_repository.replace_membership(
        subscription_id,
        [
            CatalogTrack(
                video_id="quality0001",
                position=1,
                title="Measured Output",
                artist="Status Artist",
            )
        ],
    )
    media = settings.data / "Status Artist/Measured Output/quality.opus"
    media.parent.mkdir(parents=True, exist_ok=True)
    media.write_bytes(b"measured")
    track_repository.record_success(
        "quality0001",
        "Status Artist/Measured Output/quality.opus",
        codec="opus",
        bitrate_kbps=258.4,
        sample_rate_hz=48000,
        channels=2,
        measured_at=datetime(2026, 7, 27, 9, 2, tzinfo=UTC),
    )

    jobs = JobRepository(engine)
    batch_start = datetime(2026, 7, 27, 9, 0, tzinfo=UTC)
    jobs.create(
        _job(
            "job-old",
            subscription_id,
            batch_start - timedelta(seconds=31),
            status=JobStatus.COMPLETED,
        )
    )
    jobs.create(
        _job(
            "job-batch-done",
            subscription_id,
            batch_start,
            status=JobStatus.COMPLETED,
        )
    )
    jobs.create(
        _job(
            "job-active",
            subscription_id,
            batch_start + timedelta(seconds=30),
            status=JobStatus.PENDING,
            max_items=500,
        )
    )
    for index in range(1, 5):
        jobs.create(
            _job(
                f"job-next-{index}",
                subscription_id,
                batch_start + timedelta(seconds=30 + index * 10),
                status=JobStatus.PENDING,
                max_items=25 if index == 2 else None,
            )
        )
    jobs.create(
        _job(
            "job-failed",
            subscription_id,
            batch_start + timedelta(seconds=80),
            status=JobStatus.FAILED,
        )
    )

    guard_path = settings.root / "backup-state" / "quality-guard" / "status.json"
    _write_guard(guard_path, _valid_guard())

    cookies = settings.cookies_file
    cookies.parent.mkdir(parents=True, exist_ok=True)
    cookies.write_text(
        "# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tSID\tfixture\n"
    )
    three_hours_ago = datetime.now(UTC).timestamp() - 3 * 3600
    os.utime(cookies, (three_hours_ago, three_hours_ago))

    app = create_test_app(database_path)
    with TestClient(app) as client:
        services = app.state.services
        services.job_store.transition(
            "job-active",
            JobStatus.DOWNLOADING,
            progress=40,
            content_info=ContentInfo(
                title="Status Fixture",
                artist="Various Artists",
                track_count=8,
                audio_codec="opus",
                audio_bitrate=256,
            ),
            started_at=batch_start + timedelta(seconds=31),
        )
        services.log_buffer.append(
            LogEntry(
                timestamp="09:01:30",
                level="INFO",
                message="Current Artist - Current Song",
                entry_type="progress",
                event_type="track_download",
                current=2,
                total=8,
                track_title="Current Song",
                track_artist="Current Artist",
            ).model_dump_json()
        )
        services.log_buffer.append(
            LogEntry(
                timestamp="09:02:00",
                level="INFO",
                message="Downloaded private output",
                entry_type="status",
                status="success",
                file_path="/mnt/media/music/private/track.opus",
            ).model_dump_json()
        )
        yield StatusAPI(
            client=client,
            app=app,
            engine=engine,
            root=settings.root,
            guard_path=guard_path,
            subscription_id=subscription_id,
            batch_job_ids=[
                "job-batch-done",
                "job-active",
                "job-next-1",
                "job-next-2",
                "job-next-3",
                "job-next-4",
                "job-failed",
            ],
        )
    engine.dispose()


def test_status_uses_watcher_batch_boundary_and_fifo_queue(
    status_api: StatusAPI,
) -> None:
    """A gap over 30s starts a new batch; exactly 30s remains in the batch."""
    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    body = response.json()
    assert body["batch"]["job_ids"] == status_api.batch_job_ids
    assert body["batch"]["total"] == 7
    assert body["batch"]["completed"] == 1
    assert body["batch"]["active"] == 1
    assert body["batch"]["pending"] == 4
    assert body["batch"]["failed"] == 1
    assert body["batch"]["cancelled"] == 0
    assert body["batch"]["processed"] == 2
    assert body["batch"]["capped"] == 2
    assert body["batch"]["overall_progress"] == pytest.approx(240 / 7)
    assert "job-old" not in response.text


def test_status_reports_current_work_next_three_and_latest_measured_quality(
    status_api: StatusAPI,
) -> None:
    """The status snapshot mirrors the terminal watcher without probing in-browser."""
    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    body = response.json()
    assert body["current_job"]["id"] == "job-active"
    assert body["current_job"]["progress"] == 40
    assert body["current_job"]["phase"] == "downloading"
    assert body["current_track"] == {
        "title": "Current Song",
        "artist": "Current Artist",
        "current": 2,
        "total": 8,
    }
    assert [job["id"] for job in body["next_jobs"]] == [
        "job-next-1",
        "job-next-2",
        "job-next-3",
    ]
    assert body["latest_quality"] == {
        "video_id": "quality0001",
        "title": "Measured Output",
        "artist": "Status Artist",
        "codec": "opus",
        "bitrate_kbps": 258.4,
        "sample_rate_hz": 48000,
        "channels": 2,
        "measured_at": "2026-07-27T09:02:00Z",
    }


def test_status_never_exposes_media_or_guard_paths(
    status_api: StatusAPI,
) -> None:
    """The snapshot must not turn local file paths into a browser disclosure API."""
    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    body = response.json()
    serialized = response.text
    assert "/mnt/media" not in serialized
    assert "/music/private" not in serialized
    assert "output_path" not in serialized
    assert "file_path" not in serialized
    assert "container_path" not in serialized
    assert body["latest_quality"]["video_id"] == "quality0001"


def test_status_projects_only_safe_quality_guard_fields(
    status_api: StatusAPI,
) -> None:
    """Unknown guard fields, PIDs, cookie metadata, and measurement paths stay local."""
    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    guard = response.json()["quality_guard"]
    assert guard["state"] == "armed"
    assert guard["threshold_kbps"] == 150.0
    assert guard["required_streak"] == 5
    assert guard["consecutive_low"] == 2
    assert guard["last_bitrate_kbps"] == 142.25
    assert set(guard) <= {
        "state",
        "threshold_kbps",
        "required_streak",
        "consecutive_low",
        "last_bitrate_kbps",
        "last_measured_at",
    }
    assert "must-not-leak" not in response.text
    assert "4321" not in response.text


@pytest.mark.parametrize(
    "state",
    ["starting", "armed", "waiting_for_api", "triggered", "stopped"],
)
def test_status_accepts_only_documented_quality_guard_states(
    status_api: StatusAPI,
    state: str,
) -> None:
    """Every state emitted by the guard daemon remains representable."""
    guard = _valid_guard()
    guard["state"] = state
    _write_guard(status_api.guard_path, guard)

    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    assert response.json()["quality_guard"]["state"] == state


@pytest.mark.parametrize(
    "mutation",
    [
        {"state": "unknown"},
        {"threshold_kbps": True},
        {"threshold_kbps": 0},
        {"threshold_kbps": float("nan")},
        {"required_streak": True},
        {"required_streak": 0},
        {"required_streak": 1.5},
        {"low_streak": True},
        {"low_streak": -1},
        {"low_streak": 6},
        {"last_measurement": {"bitrate_kbps": float("nan")}},
        {"last_measurement": {"bitrate_kbps": -1}},
    ],
)
def test_malformed_or_unsafe_guard_values_degrade_to_unavailable(
    status_api: StatusAPI,
    mutation: dict[str, Any],
) -> None:
    """Non-finite, boolean, negative, and inconsistent numbers are not status data."""
    guard = _valid_guard()
    guard.update(mutation)
    _write_guard(status_api.guard_path, guard)

    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    assert response.json()["quality_guard"]["state"] == "unavailable"


def test_guard_reader_accepts_exactly_64_kib_but_rejects_one_byte_more(
    status_api: StatusAPI,
) -> None:
    """The defensive file-size ceiling is inclusive at 64 KiB."""
    encoded = json.dumps(_valid_guard()).encode()
    status_api.guard_path.write_bytes(encoded + b" " * (65_536 - len(encoded)))
    boundary = status_api.client.get("/api/status")

    status_api.guard_path.write_bytes(encoded + b" " * (65_537 - len(encoded)))
    too_large = status_api.client.get("/api/status")

    assert boundary.status_code == 200
    assert boundary.json()["quality_guard"]["state"] == "armed"
    assert too_large.status_code == 200
    assert too_large.json()["quality_guard"]["state"] == "unavailable"


@pytest.mark.parametrize("fixture", ["missing", "directory", "malformed"])
def test_unreadable_guard_state_does_not_break_status(
    status_api: StatusAPI,
    fixture: str,
) -> None:
    """Guard telemetry is optional; queue and cookie status must remain available."""
    status_api.guard_path.unlink()
    if fixture == "directory":
        status_api.guard_path.mkdir()
    elif fixture == "malformed":
        status_api.guard_path.write_text("{not-json")

    response = status_api.client.get("/api/status")

    assert response.status_code == 200
    body = response.json()
    assert body["quality_guard"]["state"] == "unavailable"
    assert body["batch"]["total"] == 7
    assert body["cookies"]["configured"] is True
