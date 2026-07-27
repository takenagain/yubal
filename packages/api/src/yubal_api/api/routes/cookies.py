"""Cookies management endpoints.

Handles YouTube Music authentication cookies in Netscape format.
Cookies enable access to private playlists and age-restricted content.
"""

import asyncio

from fastapi import APIRouter

from yubal_api.api.deps import CookiesFileDep, YtdlpDirDep
from yubal_api.schemas.cookies import (
    CookiesStatusResponse,
    CookiesUploadRequest,
    CookiesUploadResponse,
)
from yubal_api.services.cookie_file_service import CookieFileService

router = APIRouter(prefix="/cookies", tags=["cookies"])


@router.get("/status")
async def cookies_status(cookies_file: CookiesFileDep) -> CookiesStatusResponse:
    """Return conservative cookie age guidance without exposing content."""
    service = CookieFileService(cookies_file)
    return await asyncio.to_thread(service.status)


@router.post("")
async def upload_cookies(
    body: CookiesUploadRequest,
    cookies_file: CookiesFileDep,
    ytdlp_dir: YtdlpDirDep,
) -> CookiesUploadResponse:
    """Upload cookies.txt content (Netscape format).

    The cookie file enables downloading from private playlists
    and accessing age-restricted content on YouTube Music.
    """
    await asyncio.to_thread(ytdlp_dir.mkdir, parents=True, exist_ok=True)
    service = CookieFileService(cookies_file)
    await asyncio.to_thread(service.install, body.content)
    return CookiesUploadResponse(status="ok")


@router.delete("")
async def delete_cookies(cookies_file: CookiesFileDep) -> CookiesUploadResponse:
    """Delete the cookies file."""
    if await asyncio.to_thread(cookies_file.exists):
        await asyncio.to_thread(cookies_file.unlink)
    return CookiesUploadResponse(status="ok")
