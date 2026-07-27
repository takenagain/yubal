"""Watcher-equivalent browser status endpoint."""

from fastapi import APIRouter

from yubal_api.api.deps import StatusServiceDep
from yubal_api.schemas.status import BackupStatusResponse

router = APIRouter(tags=["status"])


@router.get("/status", response_model=BackupStatusResponse)
def backup_status(service: StatusServiceDep) -> BackupStatusResponse:
    """Return a path-free queue, quality, guard, and cookie snapshot."""
    return service.snapshot()
