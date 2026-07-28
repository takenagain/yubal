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
    recovered_jobs: list[object] = []
    services.job_store.recover.return_value = recovered_jobs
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
    services.job_executor.recover_track_transactions.assert_called_once_with(
        recovered_jobs
    )
    services.job_executor.reconcile_terminal_track_intents.assert_called_once_with(
        recovered_jobs
    )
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


@pytest.mark.enable_socket
def test_create_services_wires_track_pipeline_with_existing_polite_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Direct-track jobs inherit the same library, cookies, pacing, and retries."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    monkeypatch.setenv("YUBAL_CONFIG", str(tmp_path / "config"))
    monkeypatch.setenv("YUBAL_DATA", str(tmp_path / "music"))
    monkeypatch.setenv("YUBAL_TEMP", str(tmp_path / "temp"))
    monkeypatch.setenv("YUBAL_AUDIO_FORMAT", "mp3")
    monkeypatch.setenv("YUBAL_YTDLP_SLEEP_REQUESTS_SECONDS", "1.5")
    monkeypatch.setenv("YUBAL_YTDLP_SLEEP_INTERVAL_SECONDS", "2.5")
    monkeypatch.setenv("YUBAL_YTDLP_MAX_SLEEP_INTERVAL_SECONDS", "6")
    monkeypatch.setenv("YUBAL_YTDLP_MAX_RETRIES", "7")
    monkeypatch.setenv("YUBAL_YTDLP_RETRY_BACKOFF_BASE_SECONDS", "3")
    monkeypatch.setenv("YUBAL_YTDLP_RETRY_BACKOFF_MAX_SECONDS", "45")
    monkeypatch.setenv("YUBAL_YTMUSICAPI_SLEEP_MIN_SECONDS", "2.5")
    monkeypatch.setenv("YUBAL_YTMUSICAPI_SLEEP_MAX_SECONDS", "6")
    monkeypatch.setenv("YUBAL_YTMUSICAPI_REQUEST_TIMEOUT_SECONDS", "20")
    monkeypatch.setenv("YUBAL_YTMUSICAPI_MAX_RETRIES", "8")
    monkeypatch.setenv("YUBAL_YTMUSICAPI_RETRY_BACKOFF_BASE_SECONDS", "4")
    monkeypatch.setenv("YUBAL_YTMUSICAPI_RETRY_BACKOFF_MAX_SECONDS", "60")
    from yubal import AudioCodec
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module
    from yubal_api.services.track_download_service import (
        TrackDownloadService,
        YubalTrackPipeline,
    )

    captured: dict[str, object] = {}

    class CaptureExecutor(app_module.JobExecutor):
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    app_module.create_services(
        MagicMock(), MagicMock(), MagicMock(), executor_class=CaptureExecutor
    )

    service = cast(TrackDownloadService, captured["track_download_service"])
    pipeline = cast(YubalTrackPipeline, service.pipeline)
    settings = get_settings()
    assert service.base_path == settings.data
    assert service.audio_format is AudioCodec.MP3
    assert pipeline.cookies_path == settings.cookies_file
    assert pipeline.ytdlp_sleep_requests_seconds == 1.5
    assert pipeline.ytdlp_sleep_interval_seconds == 2.5
    assert pipeline.ytdlp_max_sleep_interval_seconds == 6.0
    assert pipeline.ytdlp_max_retries == 7
    assert pipeline.ytdlp_retry_backoff_base_seconds == 3.0
    assert pipeline.ytdlp_retry_backoff_max_seconds == 45.0
    assert pipeline.ytmusicapi_sleep_min_seconds == 2.5
    assert pipeline.ytmusicapi_sleep_max_seconds == 6.0
    assert pipeline.ytmusicapi_request_timeout_seconds == 20.0
    assert pipeline.ytmusicapi_max_retries == 8
    assert pipeline.ytmusicapi_retry_backoff_base_seconds == 4.0
    assert pipeline.ytmusicapi_retry_backoff_max_seconds == 60.0
    get_settings.cache_clear()
