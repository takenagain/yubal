"""Application startup ordering for durable queue recovery."""

import asyncio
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

    def __init__(
        self,
        events: list[str],
        failure_phase: str | None = None,
    ) -> None:
        self._events = events
        self._failure_phase = failure_phase
        self._recovered: list[object] | None = None

    def recover_track_transactions(self, recovered: list[object]) -> None:
        assert recovered == []
        assert self._events == ["recover"]
        self._recovered = recovered
        self._events.append("track_transactions")
        if self._failure_phase == "track_transactions":
            raise RuntimeError("track transaction recovery failed")

    def reconcile_terminal_track_intents(self, recovered: list[object]) -> None:
        assert recovered is self._recovered
        assert self._events == ["recover", "track_transactions"]
        self._events.append("catalog_reconcile")
        if self._failure_phase == "catalog_reconcile":
            raise RuntimeError("catalog reconciliation failed")

    def resume_pending_jobs(self) -> None:
        assert self._events == [
            "recover",
            "track_transactions",
            "catalog_reconcile",
        ]
        self._events.append("resume")

    def begin_shutdown(self) -> int:
        self._events.append("executor_shutdown")
        return 0

    async def drain(self) -> bool:
        self._events.append("drain")
        return True


class StartupScheduler:
    """Controlled scheduler boundary that requires queue claiming first."""

    def __init__(self, events: list[str]) -> None:
        self._events = events
        self.started = False

    def start(self) -> None:
        assert self._events == [
            "recover",
            "track_transactions",
            "catalog_reconcile",
            "resume",
        ]
        self._events.append("scheduler_start")
        self.started = True

    async def stop(self) -> None:
        self._events.append("scheduler_stop")


class ShutdownOrderedScheduler(StartupScheduler):
    """Scheduler fake that exposes whether shutdown gate was entered first."""

    async def stop(self) -> None:
        assert self._events == [
            "recover",
            "track_transactions",
            "catalog_reconcile",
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


class WorkerDrainingExecutor(StartupExecutor):
    """A real asyncio worker whose completion is required before close."""

    def __init__(self, events: list[str]) -> None:
        super().__init__(events)
        self._finish_worker = asyncio.Event()
        self._worker: asyncio.Task[None] | None = None

    def resume_pending_jobs(self) -> None:
        super().resume_pending_jobs()
        self._worker = asyncio.create_task(self._run_worker())

    async def _run_worker(self) -> None:
        self._events.append("worker_started")
        await self._finish_worker.wait()
        self._events.append("worker_finished")

    def begin_shutdown(self) -> int:
        cancelled = super().begin_shutdown()
        self._finish_worker.set()
        return cancelled

    async def drain(self) -> bool:
        self._events.append("drain")
        assert self._worker is not None
        await self._worker
        return True

    async def wait_for_worker(self) -> None:
        """Test cleanup for a worker if a failing assertion interrupts the test."""
        self._finish_worker.set()
        if self._worker is not None:
            await self._worker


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
        assert events == [
            "recover",
            "track_transactions",
            "catalog_reconcile",
            "resume",
            "scheduler_start",
        ]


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

    assert events == ["recover", "executor_shutdown", "drain", "close"]
    assert scheduler.started is False


@pytest.mark.enable_socket
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure_phase", "message", "startup_events"),
    [
        (
            "track_transactions",
            "track transaction recovery failed",
            ["recover", "track_transactions"],
        ),
        (
            "catalog_reconcile",
            "catalog reconciliation failed",
            ["recover", "track_transactions", "catalog_reconcile"],
        ),
    ],
)
async def test_lifespan_stops_before_resume_when_track_repair_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    failure_phase: str,
    message: str,
    startup_events: list[str],
) -> None:
    """Unsafe filesystem or catalog recovery prevents worker dispatch."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = StartupScheduler(events)
    executor = StartupExecutor(events, failure_phase)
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

    with pytest.raises(RuntimeError, match=message):
        async with app_module.lifespan(FastAPI()):
            pass

    assert events == [
        *startup_events,
        "executor_shutdown",
        "drain",
        "close",
    ]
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
        "track_transactions",
        "catalog_reconcile",
        "resume",
        "scheduler_start",
        "executor_shutdown",
        "scheduler_stop",
        "drain",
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
        "track_transactions",
        "catalog_reconcile",
        "resume",
        "scheduler_start",
        "executor_shutdown",
        "drain",
        "close",
    ]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_drains_recovered_worker_before_closing_after_start_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A scheduler-start failure waits for a recovered worker before close."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = FailingStartupScheduler(events)
    executor = WorkerDrainingExecutor(events)

    def close() -> None:
        assert executor._worker is not None and executor._worker.done()
        events.append("close")

    services = SimpleNamespace(
        job_store=StartupStore(events),
        job_executor=executor,
        scheduler=scheduler,
        shutdown_coordinator=SimpleNamespace(begin_shutdown=executor.begin_shutdown),
        close=close,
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

    try:
        with pytest.raises(RuntimeError, match="scheduler start failed"):
            async with app_module.lifespan(FastAPI()):
                pass
    finally:
        await executor.wait_for_worker()

    assert events == [
        "recover",
        "track_transactions",
        "catalog_reconcile",
        "resume",
        "scheduler_start",
        "executor_shutdown",
        "drain",
        "worker_started",
        "worker_finished",
        "close",
    ]


@pytest.mark.enable_socket
@pytest.mark.asyncio
async def test_lifespan_preserves_start_error_when_cleanup_is_cancelled(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A cleanup cancellation must not mask the scheduler-start failure."""
    monkeypatch.setenv("YUBAL_ROOT", str(tmp_path))
    from yubal_api.settings import get_settings

    get_settings.cache_clear()
    from yubal_api.api import app as app_module

    events: list[str] = []
    scheduler = FailingStartupScheduler(events)
    executor = StartupExecutor(events)

    def cancelled_close() -> None:
        events.append("close")
        raise asyncio.CancelledError()

    services = SimpleNamespace(
        job_store=StartupStore(events),
        job_executor=executor,
        scheduler=scheduler,
        shutdown_coordinator=SimpleNamespace(begin_shutdown=executor.begin_shutdown),
        close=cancelled_close,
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
        "track_transactions",
        "catalog_reconcile",
        "resume",
        "scheduler_start",
        "executor_shutdown",
        "drain",
        "close",
    ]
