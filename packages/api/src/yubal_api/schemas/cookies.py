"""Cookie upload and age-guidance schemas."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel

CookieRefreshState = Literal["fresh", "recommended", "overdue", "unavailable"]


class CookiesStatusResponse(BaseModel):
    """Path- and content-free cookie age guidance."""

    configured: bool
    modified_at: datetime | None
    age_seconds: int | None
    remaining_low_seconds: int
    remaining_high_seconds: int
    refresh_state: CookieRefreshState


class CookiesUploadRequest(BaseModel):
    """Cookies upload request model."""

    content: str


class CookiesUploadResponse(BaseModel):
    """Cookies upload response model."""

    status: Literal["ok"]
