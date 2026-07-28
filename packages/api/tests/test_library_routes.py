"""Public playlist-library API contracts.

These tests deliberately exercise the complete FastAPI/database boundary.  The
only substituted component is the controlled executor already used by the API
test suite, which prevents a route test from starting external media/network
work.
"""

import hashlib
import time
from collections.abc import Callable, Generator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, SupportsIndex
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.engine import Engine
from sqlmodel import Session, SQLModel
from yubal_api.db.engine import create_db_engine
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.db.track import SubscriptionTrackRecord, TrackRecord
from yubal_api.db.track_repository import CatalogTrack, TrackRepository
from yubal_api.domain.enums import JobStatus
from yubal_api.domain.job import ContentInfo
from yubal_api.services.catalog_bootstrap import CatalogBootstrap
from yubal_api.services.catalog_service import CatalogService
from yubal_api.services.job_executor import JobExecutor
from yubal_api.services.job_store import JobStore
from yubal_api.services.library_service import LibraryService
from yubal_api.services.sync_service import SyncResult, SyncService
from yubal_api.settings import get_settings

pytestmark = pytest.mark.enable_socket

UNKNOWN_VIDEO = "unknown0001"
MISSING_VIDEO = "missing0001"
QUEUED_VIDEO = "queued00001"
HIGH_VIDEO = "high0000001"
FAILED_VIDEO = "failed00001"
REPLACING_VIDEO = "replace0001"
RETURNED_VIDEO = "return00001"
NONMEMBER_VIDEO = "outsider001"


@dataclass
class LibraryAPI:
    """An isolated application with real catalog persistence and fixture media."""

    client: TestClient
    app: FastAPI
    engine: Engine
    tracks: TrackRepository
    subscription_id: UUID
    second_subscription_id: UUID
    data: Path


def _write_media(data: Path, relative: str, content: bytes = b"audio") -> Path:
    output = data / relative
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(content)
    return output


@pytest.fixture
def library_api(
    create_test_app: Callable[[Path], FastAPI],
    tmp_path: Path,
) -> Generator[LibraryAPI, None, None]:
    """Seed all six catalog states, including a repeated playlist occurrence."""
    settings = get_settings()
    settings.data.mkdir(parents=True, exist_ok=True)
    database_path = tmp_path / "library.db"
    engine = create_db_engine(database_path)
    SQLModel.metadata.create_all(engine)

    subscriptions = SubscriptionRepository(engine)
    subscription = subscriptions.create(
        Subscription(
            id=UUID(int=101),
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=PLlibrary",
            name="Library Fixture",
            max_items=500,
            thumbnail_url="https://i.ytimg.com/fixture.jpg",
            created_at=datetime(2026, 7, 27, 12, tzinfo=UTC),
        )
    )
    second_subscription = subscriptions.create(
        Subscription(
            id=UUID(int=102),
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=PLshared",
            name="Shared Fixture",
            created_at=datetime(2026, 7, 27, 11, tzinfo=UTC),
        )
    )

    tracks = TrackRepository(engine)
    tracks.replace_membership(
        subscription.id,
        [
            CatalogTrack(
                video_id=UNKNOWN_VIDEO,
                position=1,
                title="Unknown Song",
                artist="Alpha",
            ),
            CatalogTrack(
                video_id=MISSING_VIDEO,
                position=2,
                title="Persisted Download Is Gone",
                artist="Beta",
            ),
            CatalogTrack(
                video_id=QUEUED_VIDEO,
                position=3,
                title="Queued Song",
                artist="Gamma",
                download_status="queued",
            ),
            CatalogTrack(
                video_id=HIGH_VIDEO,
                position=4,
                title="High Quality",
                artist="Delta",
                album="Literal Search",
            ),
            CatalogTrack(
                video_id=FAILED_VIDEO,
                position=5,
                title="Failed But Original Survived",
                artist="Echo",
            ),
            CatalogTrack(
                video_id=REPLACING_VIDEO,
                position=6,
                title="Replacement In Progress",
                artist="Foxtrot",
            ),
            CatalogTrack(
                video_id=RETURNED_VIDEO,
                position=7,
                title="100%_Real",
                artist="CaseFold Artist",
                album="Recovered Album",
            ),
            # Repeated playlist occurrences are distinct rows, not deduplicated
            # presentation artifacts.
            CatalogTrack(
                video_id=HIGH_VIDEO,
                position=8,
                title="High Quality",
                artist="Delta",
                album="Literal Search",
            ),
        ],
    )
    tracks.replace_membership(
        second_subscription.id,
        [
            CatalogTrack(
                video_id=HIGH_VIDEO,
                position=1,
                title="High Quality",
                artist="Delta",
                album="Literal Search",
            )
        ],
    )

    missing_relative = "Beta/Gone/missing.opus"
    tracks.record_success(
        MISSING_VIDEO,
        missing_relative,
        codec="opus",
        bitrate_kbps=100.0,
        sample_rate_hz=48000,
        channels=2,
    )

    high_relative = "Delta/Literal Search/high.opus"
    _write_media(settings.data, high_relative)
    tracks.record_success(
        HIGH_VIDEO,
        high_relative,
        codec="opus",
        bitrate_kbps=258.0,
        sample_rate_hz=48000,
        channels=2,
    )

    failed_relative = "Echo/Original/failed.opus"
    _write_media(settings.data, failed_relative, b"original")
    tracks.record_success(
        FAILED_VIDEO,
        failed_relative,
        codec="opus",
        bitrate_kbps=128.0,
        sample_rate_hz=48000,
        channels=2,
    )
    CatalogService(tracks, settings.data).record_failure(
        FAILED_VIDEO,
        "Cookie: SID=should-never-leak\nreplacement failed",
    )

    replacing_relative = "Foxtrot/Album/replacing.opus"
    _write_media(settings.data, replacing_relative)
    tracks.record_success(
        REPLACING_VIDEO,
        replacing_relative,
        codec="opus",
        bitrate_kbps=250.0,
    )
    tracks.update_download_result(REPLACING_VIDEO, status="replacing")

    returned_relative = "CaseFold Artist/Recovered/return.opus"
    _write_media(settings.data, returned_relative)
    tracks.record_success(
        RETURNED_VIDEO,
        returned_relative,
        codec="opus",
        bitrate_kbps=180.0,
    )
    tracks.update_download_result(RETURNED_VIDEO, status="missing")

    app = create_test_app(database_path)
    with TestClient(app) as client:
        yield LibraryAPI(
            client=client,
            app=app,
            engine=engine,
            tracks=tracks,
            subscription_id=subscription.id,
            second_subscription_id=second_subscription.id,
            data=settings.data,
        )
    engine.dispose()


def _track_ids(response: Any) -> list[str]:
    return [item["video_id"] for item in response.json()["items"]]


def _seed_large_membership(library_api: LibraryAPI) -> None:
    """Replace the primary fixture with 550 rows and three late filter matches."""
    low_quality_path = "Large Artist/Late Quality/large000540.opus"
    _write_media(library_api.data, low_quality_path)
    library_api.tracks.replace_membership(library_api.subscription_id, [])
    with Session(library_api.engine) as session, session.begin():
        for position in range(1, 551):
            video_id = f"large{position:06d}"
            is_low_quality = position == 540
            session.add(
                TrackRecord(
                    video_id=video_id,
                    title=(
                        "Late Search Needle"
                        if position == 525
                        else f"Large Track {position}"
                    ),
                    artist="Large Artist",
                    download_status=(
                        "failed"
                        if position == 530
                        else "downloaded"
                        if is_low_quality
                        else "unknown"
                    ),
                    output_path=low_quality_path if is_low_quality else None,
                    codec="opus" if is_low_quality else None,
                    bitrate_kbps=96.0 if is_low_quality else None,
                    sample_rate_hz=48000 if is_low_quality else None,
                    channels=2 if is_low_quality else None,
                )
            )
        session.flush()
        for position in range(1, 551):
            session.add(
                SubscriptionTrackRecord(
                    subscription_id=library_api.subscription_id,
                    position=position,
                    video_id=f"large{position:06d}",
                )
            )


def test_subscription_detail_reports_all_effective_catalog_count_buckets(
    library_api: LibraryAPI,
) -> None:
    """Dropping a status bucket or counting canonical IDs instead of rows is a bug."""
    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}"
    )

    assert response.status_code == 200
    body = response.json()
    assert body["catalog_counts"] == {
        "total": 8,
        "unknown": 1,
        "missing": 1,
        "queued": 1,
        "downloaded": 3,
        "failed": 1,
        "replacing": 1,
    }
    assert body["current_job"] is None
    assert body["last_completed_job"] is None


def test_subscription_list_adds_catalog_and_job_overviews_for_every_row(
    library_api: LibraryAPI,
) -> None:
    """The overview must not force the browser to issue one detail call per row."""
    response = library_api.client.get("/api/subscriptions")

    assert response.status_code == 200
    by_id = {item["id"]: item for item in response.json()["items"]}
    first = by_id[str(library_api.subscription_id)]
    second = by_id[str(library_api.second_subscription_id)]
    assert first["catalog_counts"]["total"] == 8
    assert first["catalog_counts"]["missing"] == 1
    assert second["catalog_counts"]["total"] == 1
    assert second["catalog_counts"]["downloaded"] == 1
    assert first["current_job"] is None
    assert first["last_completed_job"] is None


def test_subscriptions_has_one_enriched_get_route_and_openapi_contract(
    library_api: LibraryAPI,
) -> None:
    """Duplicate route ownership can make runtime and generated clients disagree."""
    routes = [
        route
        for route in library_api.app.routes
        if getattr(route, "path", None) == "/api/subscriptions"
        and "GET" in (getattr(route, "methods", None) or set())
    ]
    response_schema = library_api.app.openapi()["paths"]["/api/subscriptions"]["get"][
        "responses"
    ]["200"]["content"]["application/json"]["schema"]

    assert len(routes) == 1
    assert response_schema == {"$ref": "#/components/schemas/SubscriptionOverviewList"}


def test_enriched_subscription_list_preserves_enabled_and_type_filters(
    library_api: LibraryAPI,
) -> None:
    """Replacing the legacy list route must not silently discard its query filters."""
    with Session(library_api.engine) as session, session.begin():
        subscription = session.get(
            Subscription,
            library_api.second_subscription_id,
        )
        assert subscription is not None
        subscription.enabled = False

    enabled = library_api.client.get(
        "/api/subscriptions",
        params={"enabled": "true", "type": "playlist"},
    )
    disabled = library_api.client.get(
        "/api/subscriptions",
        params={"enabled": "false", "type": "playlist"},
    )

    assert enabled.status_code == 200
    assert [item["id"] for item in enabled.json()["items"]] == [
        str(library_api.subscription_id)
    ]
    assert disabled.status_code == 200
    assert [item["id"] for item in disabled.json()["items"]] == [
        str(library_api.second_subscription_id)
    ]


def test_subscription_list_builds_overviews_from_bulk_snapshots(
    library_api: LibraryAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Per-subscription job/count lookups turn the overview into an N+1 endpoint."""
    original_get_all = JobStore.get_all
    job_snapshot_calls = 0

    def count_job_snapshot(store: JobStore) -> list[Any]:
        nonlocal job_snapshot_calls
        job_snapshot_calls += 1
        return original_get_all(store)

    def reject_per_subscription_lookup(*args: Any, **kwargs: Any) -> None:
        del args, kwargs
        raise AssertionError("subscription overview used an N+1 lookup")

    monkeypatch.setattr(JobStore, "get_all", count_job_snapshot)
    monkeypatch.setattr(
        JobStore,
        "find_nonterminal_subscription",
        reject_per_subscription_lookup,
    )
    monkeypatch.setattr(
        TrackRepository,
        "catalog_counts",
        reject_per_subscription_lookup,
    )

    response = library_api.client.get("/api/subscriptions")

    assert response.status_code == 200
    assert len(response.json()["items"]) == 2
    assert job_snapshot_calls == 1


def test_subscription_overview_selects_current_and_last_successful_job(
    library_api: LibraryAPI,
) -> None:
    """A newer failed job must not replace the last successful completion summary."""
    services = library_api.app.state.services
    completed = services.job_store.create(
        "https://music.youtube.com/playlist?list=PLlibrary",
        subscription_id=library_api.subscription_id,
    )
    assert completed is not None
    services.job_store.transition(
        completed.job.id,
        JobStatus.COMPLETED,
        progress=100,
        content_info=ContentInfo(
            title="Library Fixture",
            artist="Various Artists",
            track_count=8,
        ),
    )
    services.job_store.release_active(completed.job.id)

    failed = services.job_store.create(
        "https://music.youtube.com/playlist?list=PLlibrary",
        subscription_id=library_api.subscription_id,
        no_cache=True,
    )
    assert failed is not None
    services.job_store.transition(failed.job.id, JobStatus.FAILED, progress=13)
    services.job_store.release_active(failed.job.id)

    current = services.job_store.create(
        "https://music.youtube.com/playlist?list=PLlibrary",
        subscription_id=library_api.subscription_id,
    )
    assert current is not None

    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}"
    )

    assert response.status_code == 200
    assert response.json()["current_job"]["id"] == current.job.id
    assert response.json()["last_completed_job"]["id"] == completed.job.id


def test_tracks_are_ordered_paginated_and_repeated_occurrences_count(
    library_api: LibraryAPI,
) -> None:
    """Canonical track reuse must not collapse repeated playlist positions."""
    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params={"offset": 3, "limit": 5},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 8
    assert body["offset"] == 3
    assert body["limit"] == 5
    assert [item["position"] for item in body["items"]] == [4, 5, 6, 7, 8]
    assert _track_ids(response).count(HIGH_VIDEO) == 2


def test_large_subscription_detail_and_track_page_count_every_membership(
    library_api: LibraryAPI,
) -> None:
    """An implicit repository page limit must not cap detail totals or late pages."""
    _seed_large_membership(library_api)

    detail = library_api.client.get(f"/api/subscriptions/{library_api.subscription_id}")
    page = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params={"offset": 520, "limit": 10},
    )

    assert detail.status_code == 200
    assert detail.json()["catalog_counts"]["total"] == 550
    assert page.status_code == 200
    assert page.json()["total"] == 550
    assert page.json()["offset"] == 520
    assert page.json()["limit"] == 10
    assert [item["position"] for item in page.json()["items"]] == list(range(521, 531))


@pytest.mark.parametrize(
    ("params", "expected_position"),
    [
        ({"q": "late search needle"}, 525),
        ({"status": "failed"}, 530),
        ({"quality_below": 150}, 540),
    ],
)
def test_large_subscription_filters_include_matches_after_first_repository_page(
    library_api: LibraryAPI,
    params: dict[str, str | int],
    expected_position: int,
) -> None:
    """Search, effective status, and quality filters must inspect all memberships."""
    _seed_large_membership(library_api)

    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params={**params, "limit": 1},
    )

    assert response.status_code == 200
    assert response.json()["total"] == 1
    assert [item["position"] for item in response.json()["items"]] == [
        expected_position
    ]


def test_track_response_hides_storage_paths_and_exposes_local_availability(
    library_api: LibraryAPI,
) -> None:
    """A browser must never receive the persisted or resolved filesystem path."""
    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks"
    )

    assert response.status_code == 200
    by_video = {item["video_id"]: item for item in response.json()["items"]}
    assert by_video[MISSING_VIDEO]["download_status"] == "missing"
    assert by_video[MISSING_VIDEO]["available_locally"] is False
    assert by_video[MISSING_VIDEO]["codec"] is None
    assert by_video[MISSING_VIDEO]["bitrate_kbps"] is None
    assert by_video[RETURNED_VIDEO]["download_status"] == "downloaded"
    assert by_video[RETURNED_VIDEO]["available_locally"] is True
    assert by_video[RETURNED_VIDEO]["bitrate_kbps"] == 180.0
    assert by_video[FAILED_VIDEO]["download_status"] == "failed"
    assert by_video[FAILED_VIDEO]["available_locally"] is True
    assert by_video[FAILED_VIDEO]["bitrate_kbps"] == 128.0
    assert "should-never-leak" not in by_video[FAILED_VIDEO]["last_error"]
    assert all("output_path" not in item for item in response.json()["items"])
    assert str(library_api.data) not in response.text


def _browser_last_error(
    library_api: LibraryAPI,
    unsafe_error: str,
) -> tuple[str, str]:
    """Project one persisted diagnostic through the real browser API boundary."""
    library_api.tracks.update_download_result(
        FAILED_VIDEO,
        status="failed",
        last_error=unsafe_error,
    )

    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks"
    )

    assert response.status_code == 200
    item = next(
        item for item in response.json()["items"] if item["video_id"] == FAILED_VIDEO
    )
    visible_error = item["last_error"]
    assert isinstance(visible_error, str)
    return visible_error, response.text


@pytest.mark.parametrize(
    ("unsafe_error", "expected_summary", "sentinels"),
    [
        (
            "authentication request failed: "
            "auth=ZX_AUTH_VALUE; db_password=ZX_DB_PASSWORD; "
            "openai_api_key=ZX_OPENAI_KEY; apiKey=ZX_API_KEY; "
            "accessToken=ZX_ACCESS_TOKEN; clientSecret=ZX_CLIENT_SECRET",
            "Authentication or authorization failed.",
            (
                "ZX_AUTH_VALUE",
                "ZX_DB_PASSWORD",
                "ZX_OPENAI_KEY",
                "ZX_API_KEY",
                "ZX_ACCESS_TOKEN",
                "ZX_CLIENT_SECRET",
            ),
        ),
        (
            "Cookie: SID=ZX_COOKIE_PRIMARY; SAPISID=ZX_COOKIE_SECONDARY\r\n"
            "Set-Cookie: session=ZX_SET_COOKIE_PRIMARY; "
            "csrf=ZX_SET_COOKIE_SECONDARY",
            "Authentication or authorization failed.",
            (
                "ZX_COOKIE_PRIMARY",
                "ZX_COOKIE_SECONDARY",
                "ZX_SET_COOKIE_PRIMARY",
                "ZX_SET_COOKIE_SECONDARY",
            ),
        ),
        (
            "authentication headers={'Authorization\": "
            '"Basic ZX_BASIC_MIXED", '
            r"\"Proxy-Authorization\": \"Bearer ZX_BEARER_ESCAPED\", "
            '"clientSecret": "ZX_UNCLOSED_SECRET',
            "Authentication or authorization failed.",
            (
                "ZX_BASIC_MIXED",
                "ZX_BEARER_ESCAPED",
                "ZX_UNCLOSED_SECRET",
            ),
        ),
        (
            "Authorization:\r\n Bearer\r\n ZX_FOLDED_AUTH\r\n"
            "Cookie:\n SID=ZX_FOLDED_COOKIE",
            "Authentication or authorization failed.",
            ("ZX_FOLDED_AUTH", "ZX_FOLDED_COOKIE"),
        ),
        (
            "operation failed; "
            "aBrandNewOpaqueField=ZX_ARBITRARY_ONE; "
            "x_future_material:ZX_ARBITRARY_TWO",
            "Operation failed.",
            ("ZX_ARBITRARY_ONE", "ZX_ARBITRARY_TWO"),
        ),
        (
            "filesystem failure at "
            "/srv/Miles O'Brien, Live; Deluxe/ZX_UNIX_PATH.opus; "
            r"C:\Users\Alice Smith\Bob's Mix, Live; "
            r"Deluxe\ZX_WINDOWS_PATH.opus; "
            r"\\media-server\Shared Music\Bob's Mix, Live; "
            r"Deluxe\ZX_UNC_PATH.opus; "
            "file:///srv/Shared Music/Bob's Mix, Live; "
            "Deluxe/ZX_FILE_PATH.opus",
            "Filesystem or permission operation failed.",
            (
                "ZX_UNIX_PATH",
                "ZX_WINDOWS_PATH",
                "ZX_UNC_PATH",
                "ZX_FILE_PATH",
            ),
        ),
        (
            "network request failed: "
            "https://example.invalid/ZX_URL_PATH?opaque=ZX_URL_QUERY and "
            "https://example.invalid//watch/ZX_DOUBLE_SLASH_URL",
            "Network operation failed.",
            (
                "ZX_URL_PATH",
                "ZX_URL_QUERY",
                "ZX_DOUBLE_SLASH_URL",
            ),
        ),
    ],
)
def test_track_response_exposes_only_allowlisted_diagnostic_summaries(
    library_api: LibraryAPI,
    unsafe_error: str,
    expected_summary: str,
    sentinels: tuple[str, ...],
) -> None:
    """New credential syntax and path delimiters must never bypass projection."""
    visible_error, response_text = _browser_last_error(library_api, unsafe_error)

    assert visible_error == expected_summary
    assert len(visible_error) <= 80
    for sentinel in sentinels:
        assert sentinel not in response_text
        digest = hashlib.sha256(sentinel.encode()).hexdigest()
        assert digest not in response_text


@pytest.mark.parametrize(
    ("unsafe_error", "expected_summary", "sentinel"),
    [
        (
            "download timed out while waiting for ZX_TIMEOUT",
            "Operation timed out.",
            "ZX_TIMEOUT",
        ),
        (
            "HTTP 429 Too Many Requests ZX_RATE_LIMIT",
            "Request was rate limited. (HTTP 429)",
            "ZX_RATE_LIMIT",
        ),
        (
            "HTTP 401 Unauthorized ZX_AUTH_401",
            "Authentication or authorization failed. (HTTP 401)",
            "ZX_AUTH_401",
        ),
        (
            "HTTP 403 Forbidden ZX_AUTH_403",
            "Authentication or authorization failed. (HTTP 403)",
            "ZX_AUTH_403",
        ),
        (
            "HTTP 404 Not Found ZX_UNAVAILABLE",
            "Remote service or resource was unavailable. (HTTP 404)",
            "ZX_UNAVAILABLE",
        ),
        (
            "unsupported audio media format ZX_UNSUPPORTED",
            "Unsupported media.",
            "ZX_UNSUPPORTED",
        ),
        (
            "metadata extraction failed ZX_METADATA",
            "Metadata operation failed.",
            "ZX_METADATA",
        ),
        (
            "ffprobe quality analysis failed ZX_PROBE",
            "Media probe or quality analysis failed.",
            "ZX_PROBE",
        ),
        (
            "filesystem PermissionError reading /tmp/ZX_FILESYSTEM",
            "Filesystem or permission operation failed.",
            "ZX_FILESYSTEM",
        ),
        (
            "operation was cancelled ZX_CANCELLED",
            "Operation was cancelled.",
            "ZX_CANCELLED",
        ),
        (
            "DNS network connection failed ZX_NETWORK",
            "Network operation failed.",
            "ZX_NETWORK",
        ),
        (
            "HTTP 429 Unauthorized timeout ZX_STATUS_PRIORITY",
            "Request was rate limited. (HTTP 429)",
            "ZX_STATUS_PRIORITY",
        ),
        (
            "benign unknown diagnostic ZX_BENIGN_UNKNOWN",
            "Operation failed.",
            "ZX_BENIGN_UNKNOWN",
        ),
    ],
)
def test_track_response_preserves_only_fixed_useful_error_categories(
    library_api: LibraryAPI,
    unsafe_error: str,
    expected_summary: str,
    sentinel: str,
) -> None:
    """Known failure classes stay useful without echoing diagnostic details."""
    visible_error, response_text = _browser_last_error(library_api, unsafe_error)

    assert visible_error == expected_summary
    assert sentinel not in response_text


def test_error_summary_bounds_raw_input_before_classification() -> None:
    """Classification must slice hostile diagnostics before all text analysis."""
    slice_stops: list[int] = []

    class SliceObservedString(str):
        def __getitem__(
            self,
            key: "SupportsIndex | slice[SupportsIndex | None]",
        ) -> str:
            if isinstance(key, slice) and key.stop is not None:
                slice_stops.append(int(key.stop))
            return super().__getitem__(key)

    raw_error = SliceObservedString("ZX_MILLION_DIRECT" + "." * 999_983)

    visible_error = LibraryService._sanitize_error(raw_error)

    assert slice_stops
    assert slice_stops == [4_096]
    assert visible_error == "Operation failed."
    assert "ZX_MILLION_DIRECT" not in visible_error


def test_track_response_does_not_echo_a_million_character_diagnostic(
    library_api: LibraryAPI,
) -> None:
    """A very large persisted value must still cross the route as one safe literal."""
    sentinel = "ZX_MILLION_ROUTE"
    unsafe_error = sentinel + "." * (1_000_000 - len(sentinel))

    visible_error, response_text = _browser_last_error(library_api, unsafe_error)

    assert visible_error == "Operation failed."
    assert sentinel not in response_text


@pytest.mark.parametrize("unsafe_kind", ["directory", "escape", "symlink"])
def test_effective_projection_rejects_non_regular_or_escaping_targets(
    library_api: LibraryAPI,
    tmp_path: Path,
    unsafe_kind: str,
) -> None:
    """Only a regular file contained by the configured library is locally usable."""
    relative = "Beta/Gone/unsafe.opus"
    configured = library_api.data / relative
    configured.parent.mkdir(parents=True, exist_ok=True)
    if unsafe_kind == "directory":
        configured.mkdir()
    elif unsafe_kind == "escape":
        outside = library_api.data.parent / "outside.opus"
        outside.write_bytes(b"secret")
        relative = "../outside.opus"
    else:
        outside = tmp_path / "symlink-target.opus"
        outside.write_bytes(b"secret")
        configured.symlink_to(outside)

    with Session(library_api.engine) as session, session.begin():
        record = session.get(TrackRecord, MISSING_VIDEO)
        assert record is not None
        record.output_path = relative
        record.download_status = "downloaded"
        record.codec = "opus"
        record.bitrate_kbps = 333.0

    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params={"status": "missing"},
    )

    assert response.status_code == 200
    item = next(
        item for item in response.json()["items"] if item["video_id"] == MISSING_VIDEO
    )
    assert item["download_status"] == "missing"
    assert item["available_locally"] is False
    assert item["codec"] is None
    assert item["bitrate_kbps"] is None
    assert "output_path" not in item


@pytest.mark.parametrize(
    ("params", "expected_positions"),
    [
        ({"q": "%_"}, [7]),
        ({"q": "casefold artist"}, [7]),
        ({"q": "RECOVERED ALBUM"}, [7]),
        ({"status": "downloaded"}, [4, 7, 8]),
        ({"status": "failed"}, [5]),
        ({"quality_below": 192}, [5, 7]),
    ],
)
def test_track_filters_use_effective_literal_case_insensitive_semantics(
    library_api: LibraryAPI,
    params: dict[str, str | int],
    expected_positions: list[int],
) -> None:
    """SQL wildcards, unavailable files, and equality at the bitrate limit are bugs."""
    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params=params,
    )

    assert response.status_code == 200
    assert [item["position"] for item in response.json()["items"]] == expected_positions
    assert response.json()["total"] == len(expected_positions)


def test_quality_filter_is_strict_and_requires_an_available_measurement(
    library_api: LibraryAPI,
) -> None:
    """The threshold is strict '<'; an absent local file cannot be low quality."""
    library_api.tracks.update_download_result(
        HIGH_VIDEO,
        status="downloaded",
        bitrate_kbps=192.0,
    )

    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params={"quality_below": 192},
    )

    assert response.status_code == 200
    assert [item["position"] for item in response.json()["items"]] == [5, 7]
    assert MISSING_VIDEO not in _track_ids(response)
    assert HIGH_VIDEO not in _track_ids(response)


@pytest.mark.parametrize(
    "params",
    [
        {"q": "x" * 201},
        {"status": "not-a-status"},
        {"quality_below": 0},
        {"quality_below": -1},
        {"offset": -1},
        {"limit": 0},
        {"limit": 501},
    ],
)
def test_track_query_rejects_out_of_contract_values(
    library_api: LibraryAPI,
    params: dict[str, str | int],
) -> None:
    """Invalid queries must fail at the API boundary rather than reach storage."""
    response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params=params,
    )

    assert response.status_code == 422


def test_track_query_accepts_documented_defaults_and_search_boundary(
    library_api: LibraryAPI,
) -> None:
    """The browser can rely on a 100-row default and a 200-character search."""
    default_response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks"
    )
    boundary_response = library_api.client.get(
        f"/api/subscriptions/{library_api.subscription_id}/tracks",
        params={"q": "x" * 200},
    )

    assert default_response.status_code == 200
    assert default_response.json()["limit"] == 100
    assert boundary_response.status_code == 200


def test_track_action_rejects_missing_subscription_and_nonmember_identically(
    library_api: LibraryAPI,
) -> None:
    """The generic 404 must not reveal whether a subscription or track exists."""
    nonmember = library_api.client.post(
        f"/api/subscriptions/{library_api.subscription_id}/tracks/"
        f"{NONMEMBER_VIDEO}/redownload"
    )
    missing_subscription = library_api.client.post(
        f"/api/subscriptions/{UUID(int=999)}/tracks/{NONMEMBER_VIDEO}/redownload"
    )

    assert nonmember.status_code == 404
    assert missing_subscription.status_code == 404
    assert nonmember.json() == missing_subscription.json()
    assert str(library_api.subscription_id) not in nonmember.text
    assert NONMEMBER_VIDEO not in nonmember.text


def test_track_download_returns_durable_job_and_deduplicates_repeat_click(
    library_api: LibraryAPI,
) -> None:
    """A repeated click reuses the nonterminal durable job instead of adding work."""
    path = (
        f"/api/subscriptions/{library_api.subscription_id}/tracks/"
        f"{MISSING_VIDEO}/download"
    )

    first = library_api.client.post(path)
    second = library_api.client.post(path)

    assert first.status_code == 202
    assert set(first.json()) == {"job_id", "deduplicated"}
    assert first.json()["deduplicated"] is False
    assert second.status_code == 202
    assert second.json() == {
        "job_id": first.json()["job_id"],
        "deduplicated": True,
    }
    persisted = library_api.app.state.services.job_store.get(first.json()["job_id"])
    assert persisted is not None
    assert persisted.track_video_id == MISSING_VIDEO
    assert persisted.replace_existing is False
    catalog_track = library_api.tracks.get_track(MISSING_VIDEO)
    assert catalog_track is not None
    assert catalog_track.download_status == "queued"


def test_track_redownload_returns_replacement_intent(
    library_api: LibraryAPI,
) -> None:
    """Redownload must persist the stronger atomic-replacement intent."""
    response = library_api.client.post(
        f"/api/subscriptions/{library_api.subscription_id}/tracks/"
        f"{HIGH_VIDEO}/redownload"
    )

    assert response.status_code == 202
    assert response.json()["deduplicated"] is False
    persisted = library_api.app.state.services.job_store.get(response.json()["job_id"])
    assert persisted is not None
    assert persisted.track_video_id == HIGH_VIDEO
    assert persisted.replace_existing is True
    catalog_track = library_api.tracks.get_track(HIGH_VIDEO)
    assert catalog_track is not None
    assert catalog_track.download_status == "replacing"


def test_normal_download_reusing_replacement_job_does_not_demote_catalog_intent(
    library_api: LibraryAPI,
) -> None:
    """The reused durable job's stronger intent controls catalog status."""
    redownload_path = (
        f"/api/subscriptions/{library_api.subscription_id}/tracks/"
        f"{HIGH_VIDEO}/redownload"
    )
    download_path = (
        f"/api/subscriptions/{library_api.subscription_id}/tracks/{HIGH_VIDEO}/download"
    )

    replacement = library_api.client.post(redownload_path)
    reused = library_api.client.post(download_path)

    assert replacement.status_code == 202
    assert reused.status_code == 202
    assert reused.json() == {
        "job_id": replacement.json()["job_id"],
        "deduplicated": True,
    }
    catalog_track = library_api.tracks.get_track(HIGH_VIDEO)
    assert catalog_track is not None
    assert catalog_track.download_status == "replacing"


def test_queue_full_track_action_returns_conflict_without_catalog_state_drift(
    library_api: LibraryAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed durable enqueue must not leave the track falsely marked queued."""
    before = library_api.tracks.get_track(MISSING_VIDEO)
    assert before is not None
    monkeypatch.setattr(JobStore, "MAX_JOBS", 0)

    response = library_api.client.post(
        f"/api/subscriptions/{library_api.subscription_id}/tracks/"
        f"{MISSING_VIDEO}/download"
    )

    assert response.status_code == 409
    assert response.json()["error"] == "queue_full"
    after = library_api.tracks.get_track(MISSING_VIDEO)
    assert after is not None
    assert after.download_status == before.download_status
    assert after.output_path == before.output_path


def test_per_subscription_catalog_refresh_returns_a_durable_job(
    library_api: LibraryAPI,
) -> None:
    """A catalog refresh uses the durable serial queue and its metadata-only mode."""
    response = library_api.client.post(
        f"/api/subscriptions/{library_api.subscription_id}/catalog"
    )

    assert response.status_code == 202
    assert set(response.json()) == {"job_id", "deduplicated"}
    persisted = library_api.app.state.services.job_store.get(response.json()["job_id"])
    assert persisted is not None
    assert persisted.mode == "catalog"


@pytest.mark.parametrize(
    ("path", "expected_job_count"),
    [
        ("/api/subscriptions/catalog", 2),
        (f"/api/subscriptions/{UUID(int=101)}/catalog", 1),
        (
            f"/api/subscriptions/{UUID(int=101)}/tracks/{MISSING_VIDEO}/download",
            1,
        ),
        (
            f"/api/subscriptions/{UUID(int=101)}/tracks/{HIGH_VIDEO}/redownload",
            1,
        ),
    ],
)
def test_idle_library_enqueue_starts_on_the_production_executor_event_loop(
    library_api: LibraryAPI,
    monkeypatch: pytest.MonkeyPatch,
    path: str,
    expected_job_count: int,
) -> None:
    """An idle API enqueue must create and finish real executor background tasks."""

    class SuccessfulTrackOperations:
        def download(
            self,
            video_id: str,
            cancel_token: Any,
            *,
            job_id: str | None = None,
        ) -> object:
            assert job_id is not None
            del video_id, cancel_token
            return object()

        def redownload(
            self,
            video_id: str,
            cancel_token: Any,
            *,
            job_id: str | None = None,
        ) -> object:
            assert job_id is not None
            del video_id, cancel_token
            return object()

        def recover_transactions(self, job_states: Any) -> None:
            del job_states

    monkeypatch.setattr(
        SyncService,
        "run",
        lambda *_args, **_kwargs: SyncResult(success=True),
    )
    services = library_api.app.state.services
    executor = JobExecutor(
        job_store=services.job_store,
        base_path=library_api.data,
        track_download_service=SuccessfulTrackOperations(),
    )
    subscriptions = SubscriptionRepository(library_api.engine)
    bootstrap = CatalogBootstrap(subscriptions, executor)
    services.job_executor = executor
    services.catalog_bootstrap = bootstrap
    services.library_service = LibraryService(
        subscriptions,
        library_api.tracks,
        services.job_store,
        executor,
        bootstrap,
        library_api.data,
    )
    services.shutdown_coordinator.set_job_executor(executor)

    response = library_api.client.post(path)

    assert response.status_code == 202
    body = response.json()
    job_ids = body.get("job_ids", [body.get("job_id")])
    assert len(job_ids) == expected_job_count
    deadline = time.monotonic() + 2
    persisted = [services.job_store.get(job_id) for job_id in job_ids]
    while (
        any(job is None or not job.status.is_finished for job in persisted)
        and time.monotonic() < deadline
    ):
        time.sleep(0.01)
        persisted = [services.job_store.get(job_id) for job_id in job_ids]
    assert all(
        job is not None and job.status is JobStatus.COMPLETED for job in persisted
    )


def test_static_catalog_route_precedes_dynamic_subscription_route(
    library_api: LibraryAPI,
) -> None:
    """The literal `/catalog` route must not be parsed as a subscription UUID."""
    response = library_api.client.post("/api/subscriptions/catalog")

    assert response.status_code == 202
    body = response.json()
    assert len(body["job_ids"]) == 2
    assert body["deduplicated"] is False


def test_global_catalog_repeat_click_reports_aggregate_deduplication(
    library_api: LibraryAPI,
) -> None:
    """Every reused catalog job makes the repeated bulk action deduplicated."""
    first = library_api.client.post("/api/subscriptions/catalog")
    second = library_api.client.post("/api/subscriptions/catalog")

    assert first.status_code == 202
    assert first.json()["deduplicated"] is False
    assert second.status_code == 202
    assert second.json() == {
        "job_ids": first.json()["job_ids"],
        "deduplicated": True,
    }


def test_global_catalog_capacity_error_reports_already_enqueued_work(
    library_api: LibraryAPI,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Operators need the durable partial result when capacity ends mid-bootstrap."""
    monkeypatch.setattr(JobStore, "MAX_JOBS", 1)

    response = library_api.client.post("/api/subscriptions/catalog")

    assert response.status_code == 409
    body = response.json()
    assert body["error"] == "queue_full"
    assert len(body["enqueued_job_ids"]) == 1
    assert body["failed_subscription_id"] == str(library_api.second_subscription_id)
    assert (
        library_api.app.state.services.job_store.get(body["enqueued_job_ids"][0])
        is not None
    )
