"""Playlist library browsing and durable catalog/track actions."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, status

from yubal_api.api.deps import LibraryServiceDep
from yubal_api.api.exceptions import (
    CatalogQueueFullError,
    QueueFullError,
)
from yubal_api.schemas.library import (
    CatalogBootstrapResponse,
    CatalogStatus,
    JobActionResponse,
    SubscriptionOverview,
    TrackPageResponse,
)
from yubal_api.services.catalog_bootstrap import CatalogBootstrapCapacityError

router = APIRouter(prefix="/subscriptions", tags=["library"])


# Literal routes must precede every /{subscription_id} route.
@router.post(
    "/catalog",
    response_model=CatalogBootstrapResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def catalog_all(service: LibraryServiceDep) -> CatalogBootstrapResponse:
    """Queue metadata-only refreshes for every enabled subscription."""
    try:
        result = service.enqueue_all_catalog()
    except CatalogBootstrapCapacityError as exc:
        raise CatalogQueueFullError(
            [job.id for job in exc.enqueued_jobs],
            exc.subscription_id,
        ) from exc
    return CatalogBootstrapResponse(
        job_ids=[job.id for job in result.jobs],
        deduplicated=result.deduplicated,
    )


@router.get("/{subscription_id}", response_model=SubscriptionOverview)
def get_subscription_overview(
    subscription_id: UUID,
    service: LibraryServiceDep,
) -> SubscriptionOverview:
    """Return one subscription's browser overview."""
    return service.get_subscription(subscription_id)


@router.get(
    "/{subscription_id}/tracks",
    response_model=TrackPageResponse,
)
def list_subscription_tracks(
    subscription_id: UUID,
    service: LibraryServiceDep,
    q: Annotated[str | None, Query(max_length=200)] = None,
    status_filter: Annotated[
        CatalogStatus | None,
        Query(alias="status"),
    ] = None,
    quality_below: Annotated[float | None, Query(gt=0)] = None,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> TrackPageResponse:
    """Search, filter, and paginate effective ordered membership rows."""
    return service.list_tracks(
        subscription_id,
        q=q,
        status=status_filter,
        quality_below=quality_below,
        offset=offset,
        limit=limit,
    )


@router.post(
    "/{subscription_id}/catalog",
    response_model=JobActionResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def catalog_subscription(
    subscription_id: UUID,
    service: LibraryServiceDep,
) -> JobActionResponse:
    """Queue one metadata-only catalog refresh."""
    result = service.enqueue_catalog(subscription_id)
    if result is None:
        raise QueueFullError()
    return JobActionResponse(
        job_id=result.job.id,
        deduplicated=result.deduplicated,
    )


def _enqueue_track(
    service: LibraryServiceDep,
    subscription_id: UUID,
    video_id: str,
    *,
    replace_existing: bool,
) -> JobActionResponse:
    result = service.enqueue_track(
        subscription_id,
        video_id,
        replace_existing=replace_existing,
    )
    if result is None:
        raise QueueFullError()
    return JobActionResponse(
        job_id=result.job.id,
        deduplicated=result.deduplicated,
    )


@router.post(
    "/{subscription_id}/tracks/{video_id}/download",
    response_model=JobActionResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def download_track(
    subscription_id: UUID,
    video_id: str,
    service: LibraryServiceDep,
) -> JobActionResponse:
    """Queue a missing member using the normal direct-track pipeline."""
    return _enqueue_track(
        service,
        subscription_id,
        video_id,
        replace_existing=False,
    )


@router.post(
    "/{subscription_id}/tracks/{video_id}/redownload",
    response_model=JobActionResponse,
    status_code=status.HTTP_202_ACCEPTED,
)
async def redownload_track(
    subscription_id: UUID,
    video_id: str,
    service: LibraryServiceDep,
) -> JobActionResponse:
    """Queue a safe atomic replacement for one playlist member."""
    return _enqueue_track(
        service,
        subscription_id,
        video_id,
        replace_existing=True,
    )
