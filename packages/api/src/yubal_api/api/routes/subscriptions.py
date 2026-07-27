"""Subscription management endpoints."""

from uuid import UUID

from fastapi import APIRouter, status

from yubal_api.api.deps import (
    LibraryServiceDep,
    SchedulerDep,
    SubscriptionServiceDep,
)
from yubal_api.api.exceptions import QueueFullError
from yubal_api.db.subscription import SubscriptionType
from yubal_api.schemas.library import SubscriptionOverviewList
from yubal_api.schemas.subscriptions import (
    SubscriptionCreate,
    SubscriptionResponse,
    SubscriptionUpdate,
    SyncResponse,
)

router = APIRouter(prefix="/subscriptions", tags=["subscriptions"])


# =============================================================================
# Sync routes MUST be registered BEFORE /{subscription_id} routes
# FastAPI matches routes in order - "sync" would be captured as a UUID otherwise
# =============================================================================


@router.post("/sync", response_model=SyncResponse)
async def sync_all_subscriptions(
    scheduler: SchedulerDep,
    no_cache: bool = False,
) -> SyncResponse:
    """Sync all enabled subscriptions."""
    result = scheduler.sync_all(no_cache=no_cache)
    return SyncResponse(job_ids=result.job_ids, deduplicated=result.deduplicated)


# =============================================================================
# CRUD routes
# =============================================================================


@router.get("", response_model=SubscriptionOverviewList)
def list_subscriptions(
    service: LibraryServiceDep,
    enabled: bool | None = None,
    type: SubscriptionType | None = None,
) -> SubscriptionOverviewList:
    """List all subscriptions with effective catalog and durable-job summaries."""
    return SubscriptionOverviewList(
        items=service.list_subscriptions(enabled=enabled, type=type)
    )


@router.post(
    "", response_model=SubscriptionResponse, status_code=status.HTTP_201_CREATED
)
def create_subscription(
    data: SubscriptionCreate,
    service: SubscriptionServiceDep,
) -> SubscriptionResponse:
    """Create a new subscription."""
    created = service.create(str(data.url), data.max_items)
    return SubscriptionResponse.model_validate(created)


@router.patch("/{subscription_id}", response_model=SubscriptionResponse)
def update_subscription(
    subscription_id: UUID,
    data: SubscriptionUpdate,
    service: SubscriptionServiceDep,
) -> SubscriptionResponse:
    """Update a subscription."""
    subscription = service.update(subscription_id, data.model_dump(exclude_unset=True))
    return SubscriptionResponse.model_validate(subscription)


@router.delete("/{subscription_id}", status_code=status.HTTP_204_NO_CONTENT)
def delete_subscription(
    subscription_id: UUID,
    service: SubscriptionServiceDep,
) -> None:
    """Delete a subscription."""
    service.delete(subscription_id)


@router.post("/{subscription_id}/sync", response_model=SyncResponse)
async def sync_subscription(
    subscription_id: UUID,
    service: SubscriptionServiceDep,
    scheduler: SchedulerDep,
    no_cache: bool = False,
) -> SyncResponse:
    """Sync a single subscription."""
    service.get(
        subscription_id
    )  # Validates existence, raises SubscriptionNotFoundError
    result = scheduler.sync_subscription(subscription_id, no_cache=no_cache)
    if result is None:
        raise QueueFullError()
    return SyncResponse(job_ids=result.job_ids, deduplicated=result.deduplicated)
