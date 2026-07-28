"""FastAPI application factory and configuration."""

import asyncio
import logging
import mimetypes
import re
import shutil
import uuid
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path
from typing import Any

from alembic import command
from alembic.config import Config
from fastapi import APIRouter, FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.utils import get_openapi
from pydantic import TypeAdapter
from rich.console import Console
from rich.logging import RichHandler
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import HTMLResponse, Response
from starlette.staticfiles import StaticFiles
from starlette.types import Scope
from yubal import APIConfig, cleanup_part_files

from yubal_api.api.container import Services
from yubal_api.api.exceptions import register_exception_handlers
from yubal_api.api.routes import (
    cookies,
    health,
    info,
    jobs,
    library,
    logs,
    scheduler,
    status,
    subscriptions,
)
from yubal_api.db import (
    JobRepository,
    SubscriptionRepository,
    TrackRepository,
    create_db_engine,
)
from yubal_api.schemas.jobs import (
    ClearedEvent,
    CreatedEvent,
    DeletedEvent,
    SnapshotEvent,
    UpdatedEvent,
)
from yubal_api.schemas.logs import LogEntry
from yubal_api.services.catalog_bootstrap import CatalogBootstrap
from yubal_api.services.catalog_service import CatalogService
from yubal_api.services.cookie_file_service import CookieFileService
from yubal_api.services.job_event_bus import JobEventBus
from yubal_api.services.job_executor import JobExecutor
from yubal_api.services.job_store import JobStore
from yubal_api.services.library_service import LibraryService
from yubal_api.services.log_buffer import BufferHandler, LogBuffer
from yubal_api.services.playlist_info_service import PlaylistInfoService
from yubal_api.services.scheduler import Scheduler
from yubal_api.services.shutdown_coordinator import ShutdownCoordinator
from yubal_api.services.status_service import StatusService
from yubal_api.services.subscription_service import SubscriptionService
from yubal_api.services.track_download_service import create_track_download_service
from yubal_api.settings import get_settings

# Global reference for shutdown suppression
_rich_console: Console | None = None


def setup_logging() -> None:
    """Configure logging with Rich handler for all loggers including uvicorn."""
    global _rich_console

    settings = get_settings()
    console = Console(force_terminal=True)
    _rich_console = console  # Store for shutdown suppression

    handler = RichHandler(
        console=console, rich_tracebacks=True, show_path=False, markup=True
    )
    handler.setFormatter(logging.Formatter("%(name)s - %(message)s", datefmt="[%X]"))

    # Configure root logger
    logging.root.handlers = [handler]
    logging.root.setLevel(settings.log_level)

    # Configure uvicorn loggers to use Rich
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers = [handler]
        uvicorn_logger.propagate = False


def setup_log_streaming(log_buffer: LogBuffer) -> None:
    """Attach buffer handler to capture logs for SSE streaming."""
    buffer_handler = BufferHandler(log_buffer)
    buffer_handler.setLevel(logging.INFO)
    logging.getLogger("yubal").addHandler(buffer_handler)
    logging.getLogger("yubal_api").addHandler(buffer_handler)


def suppress_logging() -> None:
    """Suppress most logging output during shutdown.

    Keeps ERROR level visible but suppresses INFO/WARNING to prevent
    routine messages from appearing after the shell prompt returns.
    """
    # Keep errors visible, suppress INFO/WARNING
    for handler in logging.root.handlers:
        handler.setLevel(logging.ERROR)

    # Also suppress uvicorn loggers
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        for handler in logging.getLogger(name).handlers:
            handler.setLevel(logging.ERROR)

    # Quiet the Rich console
    if _rich_console:
        _rich_console.quiet = True


setup_logging()
logger = logging.getLogger(__name__)


def run_migrations() -> None:
    """Run database migrations using Alembic."""
    alembic_ini = files("yubal_api").joinpath("alembic.ini")
    alembic_cfg = Config(str(alembic_ini))
    command.upgrade(alembic_cfg, "head")


def create_services(
    repository: SubscriptionRepository,
    job_repository: JobRepository,
    track_repository: TrackRepository,
    *,
    executor_class: type[JobExecutor] = JobExecutor,
) -> Services:
    """Create all application services with proper dependency wiring.

    Args:
        repository: Repository for subscription database operations.
        job_repository: Durable queue repository sharing the SQLite engine.

    Returns:
        Services container with all application services.
    """
    settings = get_settings()

    # Create event bus and log buffer
    job_event_bus = JobEventBus()
    log_buffer = LogBuffer()

    # Attach log streaming before services start logging
    setup_log_streaming(log_buffer)

    # Create shutdown coordinator
    shutdown_coordinator = ShutdownCoordinator()

    # Create job management services
    job_store = JobStore(
        clock=lambda: datetime.now(settings.timezone),
        id_generator=lambda: str(uuid.uuid4()),
        event_bus=job_event_bus,
        repository=job_repository,
    )

    # Create subscription service
    cookies_path = settings.cookies_file if settings.cookies_file.exists() else None
    api_config = APIConfig(
        request_sleep_min_seconds=settings.ytmusicapi_sleep_min_seconds,
        request_sleep_max_seconds=settings.ytmusicapi_sleep_max_seconds,
        request_timeout_seconds=settings.ytmusicapi_request_timeout_seconds,
        max_retries=settings.ytmusicapi_max_retries,
        retry_backoff_base_seconds=settings.ytmusicapi_retry_backoff_base_seconds,
        retry_backoff_max_seconds=settings.ytmusicapi_retry_backoff_max_seconds,
    )
    playlist_info = PlaylistInfoService(
        cookies_path=cookies_path,
        api_config=api_config,
    )
    subscription_service = SubscriptionService(
        repository=repository,
        playlist_info=playlist_info,
    )
    catalog_service = CatalogService(track_repository, settings.data)
    track_download_service = create_track_download_service(
        catalog_service,
        settings.data,
        settings.audio_format,
        audio_quality=int(settings.audio_quality),
        cookies_path=settings.cookies_file,
        fetch_lyrics=settings.fetch_lyrics,
        ytmusic_lyrics_fallback=settings.ytmusic_lyrics_fallback,
        apply_replaygain=settings.replaygain,
        ascii_filenames=settings.ascii_filenames,
        download_ugc=settings.download_ugc,
        ytdlp_sleep_requests_seconds=settings.ytdlp_sleep_requests_seconds,
        ytdlp_sleep_interval_seconds=settings.ytdlp_sleep_interval_seconds,
        ytdlp_max_sleep_interval_seconds=settings.ytdlp_max_sleep_interval_seconds,
        ytdlp_max_retries=settings.ytdlp_max_retries,
        ytdlp_retry_backoff_base_seconds=(settings.ytdlp_retry_backoff_base_seconds),
        ytdlp_retry_backoff_max_seconds=settings.ytdlp_retry_backoff_max_seconds,
        ytmusicapi_sleep_min_seconds=settings.ytmusicapi_sleep_min_seconds,
        ytmusicapi_sleep_max_seconds=settings.ytmusicapi_sleep_max_seconds,
        ytmusicapi_request_timeout_seconds=(
            settings.ytmusicapi_request_timeout_seconds
        ),
        ytmusicapi_max_retries=settings.ytmusicapi_max_retries,
        ytmusicapi_retry_backoff_base_seconds=(
            settings.ytmusicapi_retry_backoff_base_seconds
        ),
        ytmusicapi_retry_backoff_max_seconds=(
            settings.ytmusicapi_retry_backoff_max_seconds
        ),
    )

    job_executor = executor_class(
        job_store=job_store,
        base_path=settings.data,
        audio_format=settings.audio_format,
        audio_quality=int(settings.audio_quality),
        cookies_path=settings.cookies_file,
        fetch_lyrics=settings.fetch_lyrics,
        ytmusic_lyrics_fallback=settings.ytmusic_lyrics_fallback,
        apply_replaygain=settings.replaygain,
        ascii_filenames=settings.ascii_filenames,
        download_ugc=settings.download_ugc,
        subscription_service=subscription_service,
        catalog_service=catalog_service,
        track_download_service=track_download_service,
        cache_path=settings.cache_path,
        job_timeout=settings.job_timeout_seconds,
        ytdlp_sleep_requests_seconds=settings.ytdlp_sleep_requests_seconds,
        ytdlp_sleep_interval_seconds=settings.ytdlp_sleep_interval_seconds,
        ytdlp_max_sleep_interval_seconds=settings.ytdlp_max_sleep_interval_seconds,
        ytdlp_max_retries=settings.ytdlp_max_retries,
        ytdlp_retry_backoff_base_seconds=settings.ytdlp_retry_backoff_base_seconds,
        ytdlp_retry_backoff_max_seconds=settings.ytdlp_retry_backoff_max_seconds,
        ytmusicapi_sleep_min_seconds=settings.ytmusicapi_sleep_min_seconds,
        ytmusicapi_sleep_max_seconds=settings.ytmusicapi_sleep_max_seconds,
        ytmusicapi_request_timeout_seconds=(
            settings.ytmusicapi_request_timeout_seconds
        ),
        ytmusicapi_max_retries=settings.ytmusicapi_max_retries,
        ytmusicapi_retry_backoff_base_seconds=(
            settings.ytmusicapi_retry_backoff_base_seconds
        ),
        ytmusicapi_retry_backoff_max_seconds=(
            settings.ytmusicapi_retry_backoff_max_seconds
        ),
    )

    # Create scheduler
    scheduler_service = Scheduler(
        subscription_service=subscription_service,
        job_executor=job_executor,
        settings=settings,
    )
    catalog_bootstrap = CatalogBootstrap(repository, job_executor)
    cookie_file_service = CookieFileService(settings.cookies_file)
    library_service = LibraryService(
        repository,
        track_repository,
        job_store,
        job_executor,
        catalog_bootstrap,
        settings.data,
    )
    status_service = StatusService(
        job_store,
        repository,
        library_service,
        log_buffer,
        cookie_file_service,
        settings.quality_guard_status_path,
    )

    # Wire up coordinator with executor
    shutdown_coordinator.set_job_executor(job_executor)

    return Services(
        job_store=job_store,
        job_executor=job_executor,
        shutdown_coordinator=shutdown_coordinator,
        subscription_service=subscription_service,
        scheduler=scheduler_service,
        job_event_bus=job_event_bus,
        log_buffer=log_buffer,
        track_repository=track_repository,
        catalog_bootstrap=catalog_bootstrap,
        cookie_file_service=cookie_file_service,
        library_service=library_service,
        status_service=status_service,
    )


def create_api_router() -> APIRouter:
    """Create the API router with all routes under /api prefix."""
    base_path = get_settings().base_path
    api_router = APIRouter(prefix=f"{base_path}/api")
    api_router.include_router(health.router)
    api_router.include_router(info.router)
    api_router.include_router(jobs.router)
    api_router.include_router(logs.router)
    api_router.include_router(cookies.router)
    # Literal library actions must precede dynamic subscription CRUD routes so
    # /subscriptions/catalog is never parsed as a UUID.
    api_router.include_router(library.router)
    api_router.include_router(subscriptions.router)
    api_router.include_router(scheduler.router)
    api_router.include_router(status.router)
    return api_router


async def _drain_executor_after_shutdown(services: Services) -> bool:
    """Await cancelled workers without letting cleanup errors mask the cause."""
    try:
        return await services.job_executor.drain()
    except BaseException:
        logger.exception("Failed to drain job workers during shutdown")
        return False


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """Application lifespan handler for startup/shutdown."""
    settings = get_settings()
    logger.info("Starting application...")

    # Run database migrations (in thread to avoid blocking event loop)
    migration_runner = getattr(app.state, "migration_runner", run_migrations)
    await asyncio.to_thread(migration_runner)
    logger.info("Database migrations complete")

    # Create database engine
    db_path = getattr(app.state, "database_path", settings.db_path)
    engine = create_db_engine(db_path)

    # Create services with database repository
    repository = SubscriptionRepository(engine)
    job_repository = JobRepository(engine)
    track_repository = TrackRepository(engine)
    executor_class = getattr(app.state, "executor_class", JobExecutor)
    if executor_class is JobExecutor:
        services = create_services(repository, job_repository, track_repository)
    else:
        services = create_services(
            repository,
            job_repository,
            track_repository,
            executor_class=executor_class,
        )
    app.state.services = services
    logger.info("Services initialized")

    try:
        # Recovery is deliberately complete before scheduler work can enqueue a
        # competing job.  resume_pending_jobs claims one durable FIFO slot.
        recovered = services.job_store.recover()
        services.job_executor.recover_track_transactions(recovered)
        services.job_executor.reconcile_terminal_track_intents(recovered)
        services.job_executor.resume_pending_jobs()

        # Start scheduler
        services.scheduler.start()
    except BaseException:
        # Startup has no lifespan teardown after a failed pre-yield phase.
        # Stop any worker resumed before the failure, then preserve the original
        # startup error even if shutdown or cleanup also fails.
        try:
            services.shutdown_coordinator.begin_shutdown()
        except BaseException:
            logger.exception("Failed to stop jobs after startup failure")
        if await _drain_executor_after_shutdown(services):
            try:
                services.close()
            except BaseException:
                logger.exception("Failed to clean up services after startup failure")
        else:
            logger.error(
                "Skipping service cleanup because job workers are still active"
            )
        raise

    yield

    # Enter executor shutdown mode before awaiting scheduler cleanup.  This
    # closes the queue-handoff window while scheduler.stop() yields.
    services.shutdown_coordinator.begin_shutdown()

    # Stop scheduler after new worker starts have been disabled.
    await services.scheduler.stop()

    if not await _drain_executor_after_shutdown(services):
        logger.error("Skipping service cleanup because job workers are still active")
        return

    # Suppress logging to prevent post-prompt messages
    suppress_logging()

    # Clean up .part files from incomplete downloads (delegated to yubal)
    cleanup_part_files(settings.data)

    # Clean temp directory
    if settings.temp.exists():
        shutil.rmtree(settings.temp, ignore_errors=True)

    services.close()


def custom_openapi(app: FastAPI) -> dict[str, Any]:
    """Generate OpenAPI schema with SSE event types included.

    SSE event schemas aren't auto-discovered by FastAPI since they're
    returned via StreamingResponse. This function injects them into
    the OpenAPI schema so TypeScript types are generated.
    """
    if app.openapi_schema:
        return app.openapi_schema

    schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description,
        routes=app.routes,
    )

    # Inject SSE event schemas (not auto-discovered due to StreamingResponse)
    sse_models = [
        # Jobs SSE events
        (SnapshotEvent, "SnapshotEvent"),
        (CreatedEvent, "CreatedEvent"),
        (UpdatedEvent, "UpdatedEvent"),
        (DeletedEvent, "DeletedEvent"),
        (ClearedEvent, "ClearedEvent"),
        # Logs SSE event
        (LogEntry, "LogEntry"),
    ]
    for model, name in sse_models:
        json_schema = TypeAdapter(model).json_schema(
            ref_template="#/components/schemas/{model}"
        )
        defs = json_schema.pop("$defs", {})
        schema["components"]["schemas"].update(defs)
        schema["components"]["schemas"][name] = json_schema

    # Define SSE endpoint response schemas
    base_path = get_settings().base_path
    sse_endpoints = {
        f"{base_path}/api/jobs/sse": {
            "schema": {
                "oneOf": [
                    {"$ref": "#/components/schemas/SnapshotEvent"},
                    {"$ref": "#/components/schemas/CreatedEvent"},
                    {"$ref": "#/components/schemas/UpdatedEvent"},
                    {"$ref": "#/components/schemas/DeletedEvent"},
                    {"$ref": "#/components/schemas/ClearedEvent"},
                ]
            },
        },
        f"{base_path}/api/logs/sse": {
            "schema": {"$ref": "#/components/schemas/LogEntry"},
        },
    }

    # Inject response schemas into SSE endpoints
    for path, config in sse_endpoints.items():
        if path in schema["paths"]:
            schema["paths"][path]["get"]["responses"]["200"]["content"] = {
                "text/event-stream": {
                    "schema": config["schema"],
                }
            }

    app.openapi_schema = schema
    return schema


class YubalFastAPI(FastAPI):
    """FastAPI app with custom OpenAPI schema including SSE event types."""

    def openapi(self) -> dict[str, Any]:
        return custom_openapi(self)


class SPAStaticFiles(StaticFiles):
    """SPA static files with base path injection into index.html."""

    def __init__(
        self, *, base_path: str = "", directory: Path | str, **kwargs: Any
    ) -> None:
        super().__init__(directory=directory, **kwargs)
        self._base_path = base_path
        self._dir = Path(directory)
        self._cached_index: str | None = None

    def _get_index_html(self) -> str:
        """Get index.html content with base path injected (cached)."""
        if self._cached_index is None:
            html = (self._dir / "index.html").read_text()
            base_href = f"{self._base_path}/" if self._base_path else "/"
            html = re.sub(
                r'<base\s+href="/"\s*/?>',
                f'<base href="{base_href}">',
                html,
                count=1,
            )
            self._cached_index = html
        return self._cached_index

    async def get_response(self, path: str, scope: Scope) -> Response:
        """Serve static files, falling back to index.html for SPA routes."""
        if path == "." or path == "index.html":
            return HTMLResponse(self._get_index_html())
        try:
            return await super().get_response(path, scope)
        except StarletteHTTPException as ex:
            if ex.status_code == 404:
                return HTMLResponse(self._get_index_html())
            raise


def create_app(
    *,
    database_path: Path | None = None,
    executor_class: type[JobExecutor] | None = None,
    migration_runner: Callable[[], None] | None = None,
) -> FastAPI:
    """Create and configure the main FastAPI application."""
    settings = get_settings()
    base_path = settings.base_path

    app = YubalFastAPI(
        title="yubal",
        description="YouTube Music Downloader API",
        version=version("yubal_api"),
        lifespan=lifespan,
        debug=settings.debug,
        docs_url=f"{base_path}/docs",
        redoc_url=f"{base_path}/redoc",
        openapi_url=f"{base_path}/openapi.json",
    )

    if database_path is not None:
        app.state.database_path = database_path
    if executor_class is not None:
        app.state.executor_class = executor_class
    if migration_runner is not None:
        app.state.migration_runner = migration_runner

    # Register exception handlers
    register_exception_handlers(app)

    # CORS middleware (type ignore needed due to Starlette typing limitations)
    app.add_middleware(
        CORSMiddleware,  # type: ignore[arg-type]
        allow_origins=settings.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # API routes under /api prefix
    app.include_router(create_api_router())

    # Static files from YUBAL_ROOT/web/dist
    # Fix MIME types for Windows (registry defaults .js to text/plain)
    mimetypes.add_type("application/javascript", ".js")
    mimetypes.add_type("text/css", ".css")

    web_build = settings.root / "web" / "dist"
    if web_build.exists():
        mount_path = f"{base_path}/" if base_path else "/"
        app.mount(
            mount_path,
            SPAStaticFiles(base_path=base_path, directory=web_build, html=True),
            name="spa",
        )

    return app


# Create app instance for uvicorn
app = create_app()
