"""Safe cookie-file status and installation operations."""

import os
import stat
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from yubal_api.api.exceptions import CookieValidationError
from yubal_api.schemas.cookies import CookiesStatusResponse

MAX_COOKIE_BYTES = 1024 * 1024
FRESH_SECONDS = 6 * 60 * 60
GUIDANCE_SECONDS = 12 * 60 * 60


def _utc_now() -> datetime:
    """Return the current aware UTC time."""
    return datetime.now(UTC)


class CookieFileService:
    """Validate, atomically install, and describe a Netscape cookie file."""

    def __init__(
        self,
        path: Path,
        *,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self._path = path
        self._clock = clock

    def status(self) -> CookiesStatusResponse:
        """Return conservative age guidance without reading cookie content."""
        try:
            metadata = self._path.lstat()
        except OSError:
            return self._unavailable_status()

        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size <= 0:
            return self._unavailable_status()

        modified_at = datetime.fromtimestamp(metadata.st_mtime, UTC)
        age_seconds = max(
            0,
            int((self._clock().astimezone(UTC) - modified_at).total_seconds()),
        )
        if age_seconds < FRESH_SECONDS:
            refresh_state = "fresh"
        elif age_seconds < GUIDANCE_SECONDS:
            refresh_state = "recommended"
        else:
            refresh_state = "overdue"

        return CookiesStatusResponse(
            configured=True,
            modified_at=modified_at,
            age_seconds=age_seconds,
            remaining_low_seconds=max(0, FRESH_SECONDS - age_seconds),
            remaining_high_seconds=max(0, GUIDANCE_SECONDS - age_seconds),
            refresh_state=refresh_state,
        )

    def install(self, content: str) -> None:
        """Validate and atomically replace the cookie file with mode ``0600``."""
        try:
            payload = content.encode("utf-8")
        except UnicodeEncodeError as error:
            raise CookieValidationError("Cookie file is not valid UTF-8") from error
        if len(payload) > MAX_COOKIE_BYTES:
            raise CookieValidationError("Cookie file exceeds the 1 MiB limit")
        self._validate_netscape(content)

        self._path.parent.mkdir(parents=True, exist_ok=True)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{self._path.name}.",
            suffix=".tmp",
            dir=self._path.parent,
        )
        temporary_path = Path(temporary_name)
        try:
            os.fchmod(descriptor, 0o600)
            handle = os.fdopen(descriptor, "wb")
            descriptor = -1
            with handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary_path, self._path)
        finally:
            if descriptor >= 0:
                os.close(descriptor)
            temporary_path.unlink(missing_ok=True)

    @staticmethod
    def _unavailable_status() -> CookiesStatusResponse:
        return CookiesStatusResponse(
            configured=False,
            modified_at=None,
            age_seconds=None,
            remaining_low_seconds=0,
            remaining_high_seconds=0,
            refresh_state="unavailable",
        )

    @classmethod
    def _validate_netscape(cls, content: str) -> None:
        valid_rows = 0
        for line in content.splitlines():
            if not line:
                continue
            if line.startswith("#HttpOnly_"):
                row = line.removeprefix("#HttpOnly_")
            elif line.startswith("#"):
                continue
            else:
                row = line

            cls._validate_row(row)
            valid_rows += 1

        if valid_rows == 0:
            raise CookieValidationError(
                "Cookie file must contain at least one valid YouTube cookie"
            )

    @staticmethod
    def _validate_row(row: str) -> None:
        fields = row.split("\t")
        if len(fields) != 7:
            raise CookieValidationError("Invalid Netscape cookie row")
        domain, include_subdomains, path, secure, expires, name, _value = fields

        if not CookieFileService._is_youtube_domain(domain):
            raise CookieValidationError("Cookie file contains a non-YouTube domain")
        if include_subdomains not in {"TRUE", "FALSE"}:
            raise CookieValidationError("Invalid Netscape cookie domain flag")
        if secure not in {"TRUE", "FALSE"}:
            raise CookieValidationError("Invalid Netscape cookie secure flag")
        if not path.startswith("/"):
            raise CookieValidationError("Invalid Netscape cookie path")
        if not expires.isascii() or not expires.isdecimal():
            raise CookieValidationError("Invalid Netscape cookie expiry")
        if not name:
            raise CookieValidationError("Invalid Netscape cookie name")

    @staticmethod
    def _is_youtube_domain(domain: str) -> bool:
        if not domain or domain != domain.strip():
            return False
        host = domain[1:] if domain.startswith(".") else domain
        if not host or host.startswith("."):
            return False
        host = host.lower()
        return host == "youtube.com" or host.endswith(".youtube.com")
