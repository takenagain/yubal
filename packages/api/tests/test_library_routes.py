"""Public playlist-library API contracts.

These tests deliberately exercise the complete FastAPI/database boundary.  The
only substituted component is the controlled executor already used by the API
test suite, which prevents a route test from starting external media/network
work.
"""

from collections.abc import Callable, Generator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy.engine import Engine
from sqlmodel import Session, SQLModel
from yubal_api.db.engine import create_db_engine
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.db.track import TrackRecord
from yubal_api.db.track_repository import CatalogTrack, TrackRepository
from yubal_api.domain.enums import JobStatus
from yubal_api.domain.job import ContentInfo
from yubal_api.services.catalog_service import CatalogService
from yubal_api.services.job_store import JobStore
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


def test_static_catalog_route_precedes_dynamic_subscription_route(
    library_api: LibraryAPI,
) -> None:
    """The literal `/catalog` route must not be parsed as a subscription UUID."""
    response = library_api.client.post("/api/subscriptions/catalog")

    assert response.status_code == 202
    body = response.json()
    assert len(body["job_ids"]) == 2
    assert body["deduplicated"] is False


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
