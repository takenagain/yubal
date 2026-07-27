"""Services container for dependency injection.

This module provides the Services container and dependency injection
utilities for accessing services from FastAPI routes via app.state.
"""

import logging
from dataclasses import dataclass

from fastapi import Request

from yubal_api.db.track_repository import TrackRepository
from yubal_api.services.catalog_bootstrap import CatalogBootstrap
from yubal_api.services.cookie_file_service import CookieFileService
from yubal_api.services.job_event_bus import JobEventBus
from yubal_api.services.job_executor import JobExecutor
from yubal_api.services.job_store import JobStore
from yubal_api.services.library_service import LibraryService
from yubal_api.services.log_buffer import LogBuffer
from yubal_api.services.scheduler import Scheduler
from yubal_api.services.shutdown_coordinator import ShutdownCoordinator
from yubal_api.services.status_service import StatusService
from yubal_api.services.subscription_service import SubscriptionService

logger = logging.getLogger(__name__)


@dataclass
class Services:
    """Container for application services with proper lifecycle management.

    All services are created at startup and cleaned up at shutdown.
    Stored in FastAPI's app.state for proper request scoping.
    """

    job_store: JobStore
    job_executor: JobExecutor
    shutdown_coordinator: ShutdownCoordinator
    subscription_service: SubscriptionService
    scheduler: Scheduler
    job_event_bus: JobEventBus
    log_buffer: LogBuffer
    track_repository: TrackRepository
    catalog_bootstrap: CatalogBootstrap
    cookie_file_service: CookieFileService
    library_service: LibraryService
    status_service: StatusService

    def close(self) -> None:
        """Clean up resources. Called at application shutdown."""
        logger.info("Services cleaned up")
        self.log_buffer.clear()


def get_services(request: Request) -> Services:
    """Get services from request's app state (dependency injection).

    Args:
        request: FastAPI request object.

    Returns:
        Services container.

    Raises:
        RuntimeError: If services not initialized (app not running).
    """
    services = getattr(request.app.state, "services", None)
    if services is None:
        raise RuntimeError("Services not initialized. Is the app running?")
    return services
