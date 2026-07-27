"""Tests for application service dependency wiring."""

from pathlib import Path
from types import SimpleNamespace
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
    monkeypatch.setattr(app_module, "create_services", create_services)
    monkeypatch.setattr(app_module, "cleanup_part_files", lambda _path: None)
    monkeypatch.setattr(app_module, "suppress_logging", lambda: None)

    app = FastAPI()
    async with app_module.lifespan(app):
        assert app.state.services is services

    create_services.assert_called_once_with(subscription_repository, job_repository)
    services.job_store.recover.assert_called_once_with()
    services.job_executor.resume_pending_jobs.assert_called_once_with()
