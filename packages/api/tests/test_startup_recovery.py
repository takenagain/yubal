"""Application startup ordering for durable queue recovery."""

from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI


class StartupStore:
    """Controlled durable queue boundary that records recovery."""

    def __init__(self, events: list[str], failure: Exception | None = None) -> None:
        self._events = events
        self._failure = failure

    def recover(self) -> list[object]:
        self._events.append("recover")
        if self._failure is not None:
            raise self._failure
        return []


class StartupExecutor:
    """Controlled executor boundary that requires recovery first."""

    def __init__(self, events: list[str]) -> None:
        self._events = events

    def resume_pending_jobs(self) -> None:
        assert self._events == ["recover"]
        self._events.append("resume")

    def begin_shutdown(self) -> int:
        self._events.append("executor_shutdown")
        return 0


class StartupScheduler:
    """Controlled scheduler boundary that requires queue claiming first."""

    def __init__(self, events: list[str]) -> None:
        self._events = events
        self.started = False

    def start(self) -> None:
        assert self._events == ["recover", "resume"]
        self._events.append("scheduler_start")
        self.started = True

    async def stop(self) -> None:
        self._events.append("scheduler_stop")


class ShutdownOrderedScheduler(StartupScheduler):
    """Scheduler fake that exposes whether shutdown gate was entered first."""

    async def stop(self) -> None:
        assert self._events == [
            "recover",
            "resume",
            "scheduler_start",
            "executor_shutdown",
        ]
        await super().stop()


class FailingStartupScheduler(StartupScheduler):
    """Scheduler fake that fails after a recovered worker may have launched."""

    def start(self) -> None:
        super().start()
        raise RuntimeError("scheduler start failed")


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_recovers_and_claims_before_starting_scheduler(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Scheduler work cannot race ahead of durable recovery at process boot."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = StartupScheduler(events)
    executor = StartupExecutor(events)
    services = SimpleNamespace(
        job_store=StartupStore(events),
        job_executor=executor,
        scheduler=scheduler,
        shutdown_coordinator=SimpleNamespace(begin_shutdown=executor.begin_shutdown),
        close=lambda: events.append("close"),
    )
    settings = SimpleNamespace(
        db_path=tmp_path / "yubal.db",
        data=tmp_path / "music",
        temp=tmp_path / "tmp",
    )
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "run_migrations", lambda: None)
    monkeypatch.setattr(app_module, "create_db_engine", lambda _path: object())
    monkeypatch.setattr(app_module, "SubscriptionRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "JobRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "create_services", lambda *_args: services)
    monkeypatch.setattr(app_module, "cleanup_part_files", lambda _path: None)
    monkeypatch.setattr(app_module, "suppress_logging", lambda: None)

    async with app_module.lifespan(FastAPI()):
        assert events == ["recover", "resume", "scheduler_start"]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_does_not_start_scheduler_when_recovery_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A failed durable recovery must leave scheduler work unstarted."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = StartupScheduler(events)
    executor = StartupExecutor(events)
    services = SimpleNamespace(
        job_store=StartupStore(events, RuntimeError("recovery failed")),
        job_executor=executor,
        scheduler=scheduler,
        shutdown_coordinator=SimpleNamespace(begin_shutdown=executor.begin_shutdown),
        close=lambda: events.append("close"),
    )
    settings = SimpleNamespace(
        db_path=tmp_path / "yubal.db",
        data=tmp_path / "music",
        temp=tmp_path / "tmp",
    )
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "run_migrations", lambda: None)
    monkeypatch.setattr(app_module, "create_db_engine", lambda _path: object())
    monkeypatch.setattr(app_module, "SubscriptionRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "JobRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "create_services", lambda *_args: services)

    with pytest.raises(RuntimeError, match="recovery failed"):
        async with app_module.lifespan(FastAPI()):
            pass

    assert events == ["recover", "executor_shutdown", "close"]
    assert scheduler.started is False


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_enters_executor_shutdown_before_waiting_for_scheduler(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Scheduler shutdown cannot leave a window for queue handoff to new work."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = ShutdownOrderedScheduler(events)
    executor = StartupExecutor(events)
    services = SimpleNamespace(
        job_store=StartupStore(events),
        job_executor=executor,
        scheduler=scheduler,
        shutdown_coordinator=SimpleNamespace(begin_shutdown=executor.begin_shutdown),
        close=lambda: events.append("close"),
    )
    settings = SimpleNamespace(
        db_path=tmp_path / "yubal.db",
        data=tmp_path / "music",
        temp=tmp_path / "tmp",
    )
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "run_migrations", lambda: None)
    monkeypatch.setattr(app_module, "create_db_engine", lambda _path: object())
    monkeypatch.setattr(app_module, "SubscriptionRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "JobRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "create_services", lambda *_args: services)
    monkeypatch.setattr(app_module, "cleanup_part_files", lambda _path: None)
    monkeypatch.setattr(app_module, "suppress_logging", lambda: None)

    async with app_module.lifespan(FastAPI()):
        pass

    assert events == [
        "recover",
        "resume",
        "scheduler_start",
        "executor_shutdown",
        "scheduler_stop",
        "close",
    ]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_cancels_recovered_worker_when_scheduler_start_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A post-resume startup failure cannot leave its recovered worker running."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = FailingStartupScheduler(events)
    executor = StartupExecutor(events)
    services = SimpleNamespace(
        job_store=StartupStore(events),
        job_executor=executor,
        scheduler=scheduler,
        shutdown_coordinator=SimpleNamespace(begin_shutdown=executor.begin_shutdown),
        close=lambda: events.append("close"),
    )
    settings = SimpleNamespace(
        db_path=tmp_path / "yubal.db",
        data=tmp_path / "music",
        temp=tmp_path / "tmp",
    )
    monkeypatch.setattr(app_module, "get_settings", lambda: settings)
    monkeypatch.setattr(app_module, "run_migrations", lambda: None)
    monkeypatch.setattr(app_module, "create_db_engine", lambda _path: object())
    monkeypatch.setattr(app_module, "SubscriptionRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "JobRepository", lambda _engine: object())
    monkeypatch.setattr(app_module, "create_services", lambda *_args: services)

    with pytest.raises(RuntimeError, match="scheduler start failed"):
        async with app_module.lifespan(FastAPI()):
            pass

    assert events == [
        "recover",
        "resume",
        "scheduler_start",
        "executor_shutdown",
        "close",
    ]
