"""Test fixtures and configuration for yubal-api tests.

This module provides shared fixtures organized into:
- Database fixtures: In-memory SQLite for repository tests
- Mock fixtures: Common mocks for settings and dependencies
- Factory fixtures: Builders for test data
"""

from collections.abc import Callable, Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID
from zoneinfo import ZoneInfo

import pytest
from fastapi import FastAPI
from sqlalchemy.engine import Engine
from sqlalchemy.pool import StaticPool
from sqlmodel import SQLModel, create_engine
from yubal import PhaseStats
from yubal_api.db.job_repository import JobRepository
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import ContentInfo, Job
from yubal_api.services.job_executor import (
    DEFAULT_DRAIN_TIMEOUT_SECONDS,
    JobExecutor,
)


class ControlledJobExecutor(JobExecutor):
    """Record durable claims without beginning media or network work."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.started_job_ids: list[str] = []
        self.drain_calls = 0

    def start_job(self, job: Job) -> None:
        """Keep the claimed worker slot observable and idle for the test."""
        self.started_job_ids.append(job.id)

    async def drain(
        self, timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS
    ) -> bool:
        """Record that lifespan awaited the controlled executor's cleanup."""
        self.drain_calls += 1
        return await super().drain(timeout_seconds)


# =============================================================================
# Database Fixtures
# =============================================================================


@pytest.fixture
def engine() -> Generator[Engine, None, None]:
    """Create one thread-safe in-memory SQLite database for service tests."""
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    SQLModel.metadata.create_all(engine)
    yield engine


@pytest.fixture
def repository(engine: Engine) -> SubscriptionRepository:
    """Create repository with test engine."""
    return SubscriptionRepository(engine)


@pytest.fixture
def job_repository(engine: Engine) -> JobRepository:
    """Create a job repository with the test engine."""
    return JobRepository(engine)


@pytest.fixture
def create_test_app(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Generator[Callable[[Path], FastAPI], None, None]:
    """Build an app whose lifespan uses a test database and idle executor."""
    root = tmp_path / "app-root"
    monkeypatch.setenv("YUBAL_ROOT", str(root))
    monkeypatch.setenv("YUBAL_CONFIG", str(root / "config"))
    monkeypatch.setenv("YUBAL_DATA", str(root / "data"))
    monkeypatch.setenv("YUBAL_TEMP", str(root / "temp"))
    monkeypatch.setenv("YUBAL_SCHEDULER_ENABLED", "false")

    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api.app import create_app

    def _create(database_path: Path) -> FastAPI:
        return create_app(
            database_path=database_path,
            executor_class=ControlledJobExecutor,
            migration_runner=lambda: None,
        )

    yield _create
    get_settings.cache_clear()


# =============================================================================
# Mock Fixtures
# =============================================================================


@pytest.fixture
def mock_settings() -> MagicMock:
    """Create mock settings with default values."""
    settings = MagicMock()
    settings.scheduler_enabled = True
    settings.scheduler_cron = "0 0 * * *"
    settings.timezone = ZoneInfo("UTC")
    return settings


# =============================================================================
# Time Utilities
# =============================================================================


class MockClock:
    """Mock clock for deterministic time-based testing.

    Usage:
        clock = MockClock()
        clock.advance(60)  # Advance by 60 seconds
        clock.set(datetime(2024, 6, 15, 12, 0, 0, tzinfo=UTC))
    """

    def __init__(self, initial: datetime | None = None) -> None:
        self._time = initial or datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self._time

    def advance(self, seconds: int) -> None:
        """Advance the clock by the specified seconds."""
        self._time += timedelta(seconds=seconds)

    def set(self, time: datetime) -> None:
        """Set the clock to a specific time."""
        self._time = time


class MockIdGenerator:
    """Mock ID generator for deterministic ID generation.

    Usage:
        gen = MockIdGenerator(prefix="job")
        gen()  # Returns "job-0001"
        gen()  # Returns "job-0002"
    """

    def __init__(self, prefix: str = "job") -> None:
        self._counter = 0
        self._prefix = prefix

    def __call__(self) -> str:
        self._counter += 1
        return f"{self._prefix}-{self._counter:04d}"

    def reset(self) -> None:
        """Reset the counter."""
        self._counter = 0


@pytest.fixture
def clock() -> MockClock:
    """Provide a mock clock."""
    return MockClock()


@pytest.fixture
def id_generator() -> MockIdGenerator:
    """Provide a mock ID generator."""
    return MockIdGenerator()


# =============================================================================
# Factory Fixtures
# =============================================================================


@pytest.fixture
def make_subscription() -> Callable[..., dict]:
    """Factory for creating subscription data dicts."""
    from yubal_api.db.subscription import SubscriptionType

    def _make_subscription(
        url: str = "https://music.youtube.com/playlist?list=PLtest",
        name: str = "Test Playlist",
        type: SubscriptionType = SubscriptionType.PLAYLIST,
        enabled: bool = True,
    ) -> dict:
        return {
            "type": type,
            "url": url,
            "name": name,
            "enabled": enabled,
        }

    return _make_subscription


@pytest.fixture
def make_job() -> Callable[..., Job]:
    """Build a job with stable defaults for repository tests."""

    def _make_job(
        id: str = "job-1",
        *,
        url: str | None = None,
        max_items: int | None = None,
        no_cache: bool = False,
        track_video_id: str | None = None,
        replace_existing: bool = False,
        subscription_id: UUID | None = None,
        source: JobSource = JobSource.MANUAL,
        mode: JobMode = JobMode.DOWNLOAD,
        status: JobStatus = JobStatus.PENDING,
        progress: float = 0.0,
        content_info: ContentInfo | None = None,
        download_stats: PhaseStats | None = None,
    ) -> Job:
        return Job(
            id=id,
            url=url or f"https://music.youtube.com/playlist?list={id}",
            max_items=max_items,
            no_cache=no_cache,
            track_video_id=track_video_id,
            replace_existing=replace_existing,
            subscription_id=subscription_id,
            source=source,
            mode=mode,
            status=status,
            progress=progress,
            content_info=content_info,
            download_stats=download_stats,
        )

    return _make_job
