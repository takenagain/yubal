"""Tests for application service dependency wiring."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_builds_job_repository_from_the_shared_engine(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Subscription and durable job repositories must share one SQLite engine."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    engine = object()
    subscription_repository = object()
    job_repository = object()
    track_repository = object()
    settings = SimpleNamespace(
        db_path=tmp_path / "yubal.db",
        data=tmp_path / "music",
        temp=tmp_path / "tmp",
    )
    services = SimpleNamespace(
        job_store=MagicMock(),
        job_executor=MagicMock(drain=AsyncMock(return_value=True)),
        scheduler=SimpleNamespace(start=MagicMock(), stop=AsyncMock()),
        shutdown_coordinator=MagicMock(),
        close=MagicMock(),
    )
    create_services = MagicMock(return_value=services)

    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "run_migrations", lambda: None)
    monkeypatch.setattr(app_module, "create_db_engine", lambda _path: engine)
    monkeypatch.setattr(
        app_module, "SubscriptionRepository", lambda _engine: subscription_repository
    )
    monkeypatch.setattr(
        app_module,
        "JobRepository",
        lambda _engine: job_repository,
        raising=False,
    )
    monkeypatch.setattr(
        app_module,
        "TrackRepository",
        lambda _engine: track_repository,
        raising=False,
    )
    monkeypatch.setattr(app_module, "create_services", create_services)
    monkeypatch.setattr(app_module, "cleanup_part_files", lambda _path: None)
    monkeypatch.setattr(app_module, "suppress_logging", lambda: None)

    app = FastAPI()
    async with app_module.lifespan(app):
        assert app.state.services is services

    create_services.assert_called_once_with(
        subscription_repository, job_repository, track_repository
    )
    services.job_store.recover.assert_called_once_with()
    services.job_executor.resume_pending_jobs.assert_called_once_with()
    services.job_store.create.assert_not_called()


@pytest.mark.enable_socket
def test_create_services_injects_catalog_service_into_executor(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The app owns the database-backed catalog bridge and gives it to job execution."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    monkeypatch.setenv("YUBAL_CONFIG", str(tmp_path / "config"))
    monkeypatch.setenv("YUBAL_DATA", str(tmp_path / "music"))
    monkeypatch.setenv("YUBAL_TEMP", str(tmp_path / "temp"))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module
    from yubal_api.db.track_repository import TrackRepository

    track_repository = cast(TrackRepository, MagicMock(spec=TrackRepository))
    catalog_service = object()
    captured: dict[str, object] = {}

    class CaptureExecutor(app_module.JobExecutor):
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(
        app_module,
        "CatalogService",
        lambda repository, base_path: (
            captured.update(
                catalog_repository=repository,
                catalog_base_path=base_path,
            )
            or catalog_service
        ),
    )

    app_module.create_services(
        MagicMock(), MagicMock(), track_repository, executor_class=CaptureExecutor
    )

    assert captured["catalog_repository"] is track_repository
    assert captured["catalog_service"] is catalog_service
    get_settings.cache_clear()
