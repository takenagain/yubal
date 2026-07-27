"""Cookie-age guidance and strict atomic Netscape upload contracts."""

import importlib
import os
import stat
from collections.abc import Callable, Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlmodel import SQLModel
from yubal_api.api.exceptions import CookieValidationError
from yubal_api.db.engine import create_db_engine
from yubal_api.settings import get_settings

pytestmark = pytest.mark.enable_socket

NOW = datetime(2026, 7, 27, 12, 0, tzinfo=UTC)
MAX_COOKIE_BYTES = 1024 * 1024
VALID_COOKIES = (
    "# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t0\tSID\tfixture-value\n"
)


def _cookie_service(path: Path) -> Any:
    """Load the new service lazily so the RED suite still collects pre-feature."""
    module = importlib.import_module("yubal_api.services.cookie_file_service")
    return module.CookieFileService(path, clock=lambda: NOW)


def _set_age(path: Path, age: timedelta) -> None:
    modified_at = (NOW - age).timestamp()
    os.utime(path, (modified_at, modified_at))


def _exact_sized_valid_cookie(size: int) -> str:
    prefix = VALID_COOKIES + "#"
    padding = size - len(prefix.encode())
    assert padding >= 0
    return prefix + "x" * padding


@pytest.fixture
def cookies_file(tmp_path: Path) -> Path:
    path = tmp_path / "ytdlp" / "cookies.txt"
    path.parent.mkdir(parents=True)
    path.write_text(VALID_COOKIES)
    return path


@pytest.mark.parametrize(
    ("age_hours", "state", "low", "high"),
    [
        (0, "fresh", 21_600, 43_200),
        (3, "fresh", 10_800, 32_400),
        (6, "recommended", 0, 21_600),
        (9, "recommended", 0, 10_800),
        (12, "overdue", 0, 0),
    ],
)
def test_cookie_age_boundaries_are_exact(
    cookies_file: Path,
    age_hours: int,
    state: str,
    low: int,
    high: int,
) -> None:
    """Off-by-one state or remaining-range calculations mislead the operator."""
    _set_age(cookies_file, timedelta(hours=age_hours))

    result = _cookie_service(cookies_file).status()

    assert result.configured is True
    assert result.age_seconds == age_hours * 3600
    assert result.refresh_state == state
    assert result.remaining_low_seconds == low
    assert result.remaining_high_seconds == high
    assert result.modified_at == NOW - timedelta(hours=age_hours)


def test_future_cookie_mtime_clamps_age_to_zero(cookies_file: Path) -> None:
    """Clock skew must not create negative ages or ranges longer than 12 hours."""
    future = NOW + timedelta(hours=2)
    os.utime(cookies_file, (future.timestamp(), future.timestamp()))

    result = _cookie_service(cookies_file).status()

    assert result.configured is True
    assert result.modified_at == future
    assert result.age_seconds == 0
    assert result.remaining_low_seconds == 21_600
    assert result.remaining_high_seconds == 43_200
    assert result.refresh_state == "fresh"


@pytest.mark.parametrize("fixture", ["missing", "empty", "directory", "symlink"])
def test_only_a_nonempty_regular_cookie_file_is_configured(
    tmp_path: Path,
    fixture: str,
) -> None:
    """Directories, empty files, and links are not usable authentication state."""
    path = tmp_path / "cookies.txt"
    if fixture == "empty":
        path.touch()
    elif fixture == "directory":
        path.mkdir()
    elif fixture == "symlink":
        target = tmp_path / "real-cookies.txt"
        target.write_text(VALID_COOKIES)
        path.symlink_to(target)

    result = _cookie_service(path).status()

    assert result.model_dump() == {
        "configured": False,
        "modified_at": None,
        "age_seconds": None,
        "remaining_low_seconds": 0,
        "remaining_high_seconds": 0,
        "refresh_state": "unavailable",
    }


@pytest.mark.parametrize(
    "content",
    [
        "",
        "\n# comments only\n",
        ".youtube.com\tTRUE\t/\tTRUE\t0\tSID",
        ".youtube.com TRUE / TRUE 0 SID value",
        ".youtube.com\tMAYBE\t/\tTRUE\t0\tSID\tvalue",
        ".youtube.com\tTRUE\t/\tMAYBE\t0\tSID\tvalue",
        ".youtube.com\tTRUE\t/\tTRUE\tnot-an-int\tSID\tvalue",
        ".youtube.com\tTRUE\t/\tTRUE\t-1\tSID\tvalue",
        ".youtube.com\tTRUE\t/\tTRUE\t0\t\tvalue",
        ".youtube.com\tTRUE\trelative\tTRUE\t0\tSID\tvalue",
        ".youtube.com\tTRUE\t/\tTRUE\t0\tSID\tvalue\textra",
        "youtube.com.evil\tTRUE\t/\tTRUE\t0\tSID\tvalue",
        "notyoutube.com\tTRUE\t/\tTRUE\t0\tSID\tvalue",
        "evil-youtube.com\tTRUE\t/\tTRUE\t0\tSID\tvalue",
        (
            ".youtube.com\tTRUE\t/\tTRUE\t0\tSID\tvalue\n"
            "example.com\tTRUE\t/\tTRUE\t0\tOTHER\tvalue"
        ),
    ],
)
def test_cookie_parser_rejects_malformed_or_non_youtube_rows(
    tmp_path: Path,
    content: str,
) -> None:
    """A loose first-line check must not install malformed or deceptive domains."""
    path = tmp_path / "cookies.txt"

    with pytest.raises(CookieValidationError):
        _cookie_service(path).install(content)

    assert not path.exists()


@pytest.mark.parametrize(
    "content",
    [
        ".youtube.com\tTRUE\t/\tTRUE\t0\tSID\tvalue\n",
        "youtube.com\tFALSE\t/\tFALSE\t2147483647\tSID\tvalue\n",
        "music.youtube.com\tFALSE\t/\tTRUE\t0\tSID\tvalue\n",
        (
            "# Netscape HTTP Cookie File\n"
            "#HttpOnly_.youtube.com\tTRUE\t/\tTRUE\t0\tSID\thttp-only\n"
        ),
        (
            "# a normal comment\n"
            "\n"
            ".youtube.com\tTRUE\t/\tTRUE\t0\tSID\tvalue\n"
            "www.youtube.com\tFALSE\t/\tFALSE\t0\tPREF\tvalue\n"
        ),
    ],
)
def test_cookie_parser_accepts_strict_youtube_netscape_rows(
    tmp_path: Path,
    content: str,
) -> None:
    """Host cookies, domain cookies, comments, and HttpOnly exports are valid."""
    path = tmp_path / "cookies.txt"

    _cookie_service(path).install(content)

    assert path.read_text() == content
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_cookie_upload_limit_is_exactly_one_mib_of_utf8_content(
    tmp_path: Path,
) -> None:
    """Counting Python characters instead of UTF-8 bytes can bypass the limit."""
    path = tmp_path / "cookies.txt"
    service = _cookie_service(path)
    exact = _exact_sized_valid_cookie(MAX_COOKIE_BYTES)

    service.install(exact)
    assert path.stat().st_size == MAX_COOKIE_BYTES

    multibyte_over = exact[:-1] + "é"
    assert len(multibyte_over) == len(exact)
    assert len(multibyte_over.encode()) == MAX_COOKIE_BYTES + 1
    with pytest.raises(CookieValidationError):
        service.install(multibyte_over)
    assert path.read_bytes() == exact.encode()


def test_successful_upload_uses_sibling_mode_0600_temp_fsync_and_replace(
    cookies_file: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct writes can expose partial cookies or inherit unsafe permissions."""
    module = importlib.import_module("yubal_api.services.cookie_file_service")
    real_replace = os.replace
    real_fsync = os.fsync
    replace_observation: dict[str, Any] = {}
    fsync_calls: list[int] = []

    def observe_replace(source: Path | str, destination: Path | str) -> None:
        source_path = Path(source)
        replace_observation.update(
            {
                "source": source_path,
                "destination": Path(destination),
                "mode": stat.S_IMODE(source_path.stat().st_mode),
                "content": source_path.read_text(),
            }
        )
        real_replace(source, destination)

    def observe_fsync(fd: int) -> None:
        fsync_calls.append(fd)
        real_fsync(fd)

    monkeypatch.setattr(module.os, "replace", observe_replace)
    monkeypatch.setattr(module.os, "fsync", observe_fsync)
    cookies_file.chmod(0o644)
    replacement = VALID_COOKIES.replace("fixture-value", "new-value")

    _cookie_service(cookies_file).install(replacement)

    source = replace_observation["source"]
    assert source.parent == cookies_file.parent
    assert source != cookies_file
    assert replace_observation["destination"] == cookies_file
    assert replace_observation["mode"] == 0o600
    assert replace_observation["content"] == replacement
    assert fsync_calls
    assert cookies_file.read_text() == replacement
    assert stat.S_IMODE(cookies_file.stat().st_mode) == 0o600


def test_replace_failure_preserves_old_cookie_and_cleans_staging(
    cookies_file: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An installation failure must leave the previous authenticated session intact."""
    module = importlib.import_module("yubal_api.services.cookie_file_service")
    old_content = cookies_file.read_bytes()
    siblings_before = set(cookies_file.parent.iterdir())

    def fail_replace(source: Path | str, destination: Path | str) -> None:
        del source, destination
        raise OSError("simulated replace failure")

    monkeypatch.setattr(module.os, "replace", fail_replace)

    with pytest.raises(OSError, match="simulated replace failure"):
        _cookie_service(cookies_file).install(
            VALID_COOKIES.replace("fixture-value", "replacement")
        )

    assert cookies_file.read_bytes() == old_content
    assert set(cookies_file.parent.iterdir()) == siblings_before


def test_validation_error_preserves_old_cookie_without_revealing_value(
    cookies_file: Path,
) -> None:
    """Validation diagnostics must not echo credentials and must not replace them."""
    old_content = cookies_file.read_bytes()
    secret = "SUPER-SECRET-SID"
    invalid = f"youtube.com.evil\tTRUE\t/\tTRUE\t0\tSID\t{secret}\n"

    with pytest.raises(CookieValidationError) as raised:
        _cookie_service(cookies_file).install(invalid)

    assert secret not in str(raised.value)
    assert cookies_file.read_bytes() == old_content


@pytest.fixture
def cookie_api(
    create_test_app: Callable[[Path], FastAPI],
    tmp_path: Path,
) -> Generator[tuple[TestClient, Path], None, None]:
    """Run the production cookie routes against an isolated config directory."""
    database_path = tmp_path / "cookies-api.db"
    engine = create_db_engine(database_path)
    SQLModel.metadata.create_all(engine)
    app = create_test_app(database_path)
    cookies = get_settings().cookies_file
    cookies.parent.mkdir(parents=True, exist_ok=True)
    with TestClient(app) as client:
        yield client, cookies
    engine.dispose()


def test_cookie_status_route_exposes_age_metadata_but_never_content(
    cookie_api: tuple[TestClient, Path],
) -> None:
    """The browser receives guidance metadata, not any authentication value."""
    client, path = cookie_api
    secret = "ROUTE-SECRET-SID"
    path.write_text(VALID_COOKIES.replace("fixture-value", secret))

    response = client.get("/api/cookies/status")

    assert response.status_code == 200
    body = response.json()
    assert body["configured"] is True
    assert body["modified_at"] is not None
    assert body["age_seconds"] >= 0
    assert body["remaining_low_seconds"] <= 21_600
    assert body["remaining_high_seconds"] <= 43_200
    assert body["refresh_state"] == "fresh"
    assert secret not in response.text


def test_cookie_upload_route_atomically_installs_and_refreshes_status(
    cookie_api: tuple[TestClient, Path],
) -> None:
    """The public upload route must use the strict service, not direct write_text."""
    client, path = cookie_api

    response = client.post("/api/cookies", json={"content": VALID_COOKIES})
    status_response = client.get("/api/cookies/status")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert path.read_text() == VALID_COOKIES
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert status_response.status_code == 200
    assert status_response.json()["configured"] is True
    assert status_response.json()["age_seconds"] >= 0


def test_invalid_cookie_route_response_preserves_old_file_and_hides_secret(
    cookie_api: tuple[TestClient, Path],
) -> None:
    """API validation failure is safe for both the filesystem and response body."""
    client, path = cookie_api
    path.write_text(VALID_COOKIES)
    old_content = path.read_bytes()
    secret = "ROUTE-SUPER-SECRET"
    invalid = f"youtube.com.evil\tTRUE\t/\tTRUE\t0\tSID\t{secret}\n"

    response = client.post("/api/cookies", json={"content": invalid})

    assert response.status_code == 400
    assert response.json()["error"] == "invalid_cookies"
    assert secret not in response.text
    assert path.read_bytes() == old_content


def test_cookie_route_enforces_utf8_byte_limit_and_preserves_old_file(
    cookie_api: tuple[TestClient, Path],
) -> None:
    """The route cannot bypass the service's byte-exact limit through JSON input."""
    client, path = cookie_api
    path.write_text(VALID_COOKIES)
    old_content = path.read_bytes()
    exact = _exact_sized_valid_cookie(MAX_COOKIE_BYTES)

    accepted = client.post("/api/cookies", json={"content": exact})
    assert accepted.status_code == 200
    accepted_content = path.read_bytes()
    assert len(accepted_content) == MAX_COOKIE_BYTES

    one_byte_over = exact[:-1] + "é"
    rejected = client.post("/api/cookies", json={"content": one_byte_over})
    assert rejected.status_code == 400
    assert rejected.json()["error"] == "invalid_cookies"
    assert path.read_bytes() == accepted_content
    assert path.read_bytes() != old_content
