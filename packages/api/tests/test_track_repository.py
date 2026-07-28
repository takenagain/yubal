"""Tests for the durable playlist track catalog."""

from dataclasses import replace
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from typing import Protocol, cast
from uuid import UUID

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError
from sqlmodel import SQLModel
from yubal_api.db.engine import create_db_engine
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.db.track_repository import CatalogTrack, TrackQuery, TrackRepository

SUB_A = UUID("00000000-0000-0000-0000-000000000001")
SUB_B = UUID("00000000-0000-0000-0000-000000000002")


class CatalogMigration(Protocol):
    """Alembic revision surface exercised by the migration integration test."""

    op: Operations

    def upgrade(self) -> None: ...

    def downgrade(self) -> None: ...


@pytest.fixture
def track_repository(engine: Engine) -> TrackRepository:
    """Create a catalog repository with two real subscriptions."""
    subscriptions = SubscriptionRepository(engine)
    for subscription_id in (SUB_A, SUB_B):
        subscriptions.create(
            Subscription(
                id=subscription_id,
                type=SubscriptionType.PLAYLIST,
                url=f"https://music.youtube.com/playlist?list={subscription_id}",
                name=f"Playlist {subscription_id.int}",
            )
        )
    return TrackRepository(engine)


def catalog_track(
    video_id: str,
    position: int,
    *,
    title: str | None = None,
    status: str = "unknown",
    bitrate_kbps: float | None = None,
) -> CatalogTrack:
    """Build catalog input without deriving assertions from production code."""
    return CatalogTrack(
        video_id=video_id,
        position=position,
        title=title or f"Title {video_id}",
        artist="Artist",
        album="Album",
        download_status=status,
        bitrate_kbps=bitrate_kbps,
        seen_at=datetime(2026, 7, 27, 10, position, tzinfo=UTC),
    )


def test_replace_membership_preserves_order_and_shared_track(
    track_repository: TrackRepository,
) -> None:
    """Replacing one playlist cannot duplicate a video shared by another."""
    track_repository.replace_membership(
        SUB_A,
        [catalog_track("v1", 1), catalog_track("v2", 2)],
    )
    track_repository.replace_membership(SUB_B, [catalog_track("v1", 1)])

    assert [
        row.video_id for row in track_repository.list_subscription_tracks(SUB_A).items
    ] == ["v1", "v2"]
    assert track_repository.track_count() == 2
    assert track_repository.get_subscription_track(SUB_B, "v1") is not None


def test_failed_membership_replace_keeps_previous_rows(
    track_repository: TrackRepository,
) -> None:
    """A failed replacement must roll back inserts and retain old membership."""
    track_repository.replace_membership(SUB_A, [catalog_track("old", 1)])
    invalid = catalog_track("broken", 2)
    object.__setattr__(invalid, "title", None)

    with pytest.raises(IntegrityError):
        track_repository.replace_membership(
            SUB_A,
            [catalog_track("new", 1), invalid],
        )

    result = track_repository.list_subscription_tracks(SUB_A)
    assert [row.video_id for row in result.items] == ["old"]
    assert track_repository.get_track("new") is None


def test_replace_membership_allows_repeated_video_at_distinct_positions(
    track_repository: TrackRepository,
) -> None:
    """Repeated source occurrences retain each playlist position but one track row."""
    track_repository.replace_membership(
        SUB_A,
        [catalog_track("same", 1), catalog_track("other", 2), catalog_track("same", 3)],
    )

    result = track_repository.list_subscription_tracks(SUB_A)

    assert [(row.position, row.video_id) for row in result.items] == [
        (1, "same"),
        (2, "other"),
        (3, "same"),
    ]
    assert track_repository.track_count() == 2


def test_replace_membership_rejects_duplicate_position_before_changes(
    track_repository: TrackRepository,
) -> None:
    """Two entries cannot occupy the same ordered playlist position."""
    track_repository.replace_membership(SUB_A, [catalog_track("old", 1)])

    with pytest.raises(ValueError, match="position"):
        track_repository.replace_membership(
            SUB_A,
            [catalog_track("first", 1), catalog_track("second", 1)],
        )

    assert [
        row.video_id for row in track_repository.list_subscription_tracks(SUB_A).items
    ] == ["old"]


def test_unknown_subscription_is_rejected_without_orphaning_track(
    track_repository: TrackRepository,
) -> None:
    """Membership writes require a real parent subscription before upserting tracks."""
    with pytest.raises(KeyError):
        track_repository.replace_membership(UUID(int=99), [catalog_track("orphan", 1)])

    assert track_repository.get_track("orphan") is None


def test_replace_membership_keeps_canonical_track_after_removal(
    track_repository: TrackRepository,
) -> None:
    """Replacing membership never deletes canonical track data shared by the catalog."""
    track_repository.replace_membership(SUB_A, [catalog_track("durable", 1)])
    track_repository.replace_membership(SUB_A, [])

    assert track_repository.get_track("durable") is not None
    assert track_repository.list_subscription_tracks(SUB_A).total == 0


def test_upsert_and_download_result_normalize_datetimes_to_utc(
    track_repository: TrackRepository,
) -> None:
    """SQLite round trips retain UTC-aware catalog timestamps."""
    track_repository.upsert_track(catalog_track("v1", 1))
    recorded = track_repository.update_download_result(
        "v1",
        status="downloaded",
        output_path="Artist/Album/Title.opus",
        codec="opus",
        bitrate_kbps=192.0,
        sample_rate_hz=48_000,
        channels=2,
        measured_at=datetime(2026, 7, 27, 14, 30),
        downloaded_at=datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )

    assert recorded.measured_at == datetime(2026, 7, 27, 14, 30, tzinfo=UTC)
    fetched = track_repository.get_track("v1")
    assert fetched is not None
    assert fetched.downloaded_at == datetime(2026, 7, 27, 14, 31, tzinfo=UTC)
    assert fetched.codec == "opus"


def test_metadata_refresh_preserves_existing_download_result(
    track_repository: TrackRepository,
) -> None:
    """Extraction metadata must not erase durable local-audio facts."""
    track_repository.replace_membership(SUB_A, [catalog_track("v1", 1)])
    track_repository.update_download_result(
        "v1",
        status="downloaded",
        output_path="Artist/Album/Title.opus",
        codec="opus",
        bitrate_kbps=192.0,
        measured_at=datetime(2026, 7, 27, 14, 30, tzinfo=UTC),
        downloaded_at=datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )
    refreshed = catalog_track("v1", 1, title="Corrected title")

    track_repository.replace_membership(SUB_A, [refreshed])

    track = track_repository.get_track("v1")
    assert track is not None
    assert (track.title, track.download_status, track.output_path) == (
        "Corrected title",
        "downloaded",
        "Artist/Album/Title.opus",
    )
    assert (track.codec, track.bitrate_kbps, track.downloaded_at) == (
        "opus",
        192.0,
        datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )


def test_failure_result_preserves_existing_local_audio_facts(
    track_repository: TrackRepository,
) -> None:
    """A failed retry retains the last usable output and measured quality."""
    track_repository.upsert_track(catalog_track("v1", 1))
    track_repository.update_download_result(
        "v1",
        status="downloaded",
        output_path="Artist/Album/Title.opus",
        codec="opus",
        bitrate_kbps=192.0,
        sample_rate_hz=48_000,
        channels=2,
        measured_at=datetime(2026, 7, 27, 14, 30, tzinfo=UTC),
        downloaded_at=datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )

    track_repository.record_failure("v1", "temporary network error")

    track = track_repository.get_track("v1")
    assert track is not None
    assert (track.download_status, track.last_error, track.output_path) == (
        "failed",
        "temporary network error",
        "Artist/Album/Title.opus",
    )
    assert (
        track.codec,
        track.bitrate_kbps,
        track.sample_rate_hz,
        track.channels,
        track.measured_at,
        track.downloaded_at,
    ) == (
        "opus",
        192.0,
        48_000,
        2,
        datetime(2026, 7, 27, 14, 30, tzinfo=UTC),
        datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )


def test_primary_failed_result_preserves_existing_local_audio_facts(
    track_repository: TrackRepository,
) -> None:
    """The primary result API keeps a usable output when a retry fails."""
    track_repository.upsert_track(catalog_track("v1", 1))
    track_repository.update_download_result(
        "v1",
        status="downloaded",
        output_path="Artist/Album/Title.opus",
        codec="opus",
        bitrate_kbps=192.0,
        sample_rate_hz=48_000,
        channels=2,
        measured_at=datetime(2026, 7, 27, 14, 30, tzinfo=UTC),
        downloaded_at=datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )

    track_repository.update_download_result(
        "v1", status="failed", last_error="temporary network error"
    )

    track = track_repository.get_track("v1")
    assert track is not None
    assert (track.download_status, track.last_error, track.output_path) == (
        "failed",
        "temporary network error",
        "Artist/Album/Title.opus",
    )
    assert (
        track.codec,
        track.bitrate_kbps,
        track.sample_rate_hz,
        track.channels,
        track.measured_at,
        track.downloaded_at,
    ) == (
        "opus",
        192.0,
        48_000,
        2,
        datetime(2026, 7, 27, 14, 30, tzinfo=UTC),
        datetime(2026, 7, 27, 14, 31, tzinfo=UTC),
    )


def test_successful_result_can_explicitly_clear_old_audio_facts(
    track_repository: TrackRepository,
) -> None:
    """A successful result can deliberately clear stale output and measurements."""
    track_repository.upsert_track(catalog_track("v1", 1))
    track_repository.update_download_result(
        "v1",
        status="downloaded",
        output_path="Artist/Album/Title.opus",
        codec="opus",
        bitrate_kbps=192.0,
        measured_at=datetime(2026, 7, 27, 14, 30, tzinfo=UTC),
    )

    track_repository.update_download_result(
        "v1",
        status="downloaded",
        output_path=None,
        codec=None,
        bitrate_kbps=None,
        sample_rate_hz=None,
        channels=None,
        measured_at=None,
        downloaded_at=None,
    )

    track = track_repository.get_track("v1")
    assert track is not None
    assert (
        track.output_path,
        track.codec,
        track.bitrate_kbps,
        track.sample_rate_hz,
        track.channels,
        track.measured_at,
        track.downloaded_at,
    ) == (None, None, None, None, None, None, None)


@pytest.mark.parametrize(
    "output_path",
    ["", ".", "/library/track.opus", "../track.opus", "C:track.opus"],
)
def test_catalog_input_rejects_non_relative_output_path_atomically(
    track_repository: TrackRepository, output_path: str
) -> None:
    """Catalog metadata cannot introduce a path outside the configured library."""
    track_repository.replace_membership(SUB_A, [catalog_track("old", 1)])
    invalid = replace(catalog_track("new", 1), output_path=output_path)

    with pytest.raises(ValueError, match="library-relative"):
        track_repository.replace_membership(SUB_A, [invalid])

    assert [
        row.video_id for row in track_repository.list_subscription_tracks(SUB_A).items
    ] == ["old"]
    assert track_repository.get_track("new") is None


@pytest.mark.parametrize(
    "output_path",
    ["", ".", "/library/track.opus", "a/../track.opus", "C:track.opus"],
)
def test_result_updates_reject_non_relative_output_path_without_losing_facts(
    track_repository: TrackRepository, output_path: str
) -> None:
    """Result path validation runs before mutating the existing catalog record."""
    track_repository.upsert_track(catalog_track("v1", 1))
    track_repository.record_success(
        "v1", "Artist/Album/Title.opus", codec="opus", bitrate_kbps=192.0
    )

    with pytest.raises(ValueError, match="library-relative"):
        track_repository.update_download_result(
            "v1", status="downloaded", output_path=output_path
        )

    track = track_repository.get_track("v1")
    assert track is not None
    assert (track.output_path, track.codec, track.bitrate_kbps) == (
        "Artist/Album/Title.opus",
        "opus",
        192.0,
    )


def test_record_success_rejects_non_relative_output_path(
    track_repository: TrackRepository,
) -> None:
    """The success helper uses the same lexical output-path validation."""
    track_repository.upsert_track(catalog_track("v1", 1))

    with pytest.raises(ValueError, match="library-relative"):
        track_repository.record_success("v1", "/library/track.opus")

    track = track_repository.get_track("v1")
    assert track is not None
    assert track.output_path is None


def test_invalid_catalog_status_is_rejected_before_writes(
    track_repository: TrackRepository,
) -> None:
    """Repository input accepts only the finite durable catalog status set."""
    invalid = replace(catalog_track("invalid", 1), download_status="invented")

    with pytest.raises(ValueError, match="download_status"):
        track_repository.upsert_track(invalid)

    assert track_repository.get_track("invalid") is None


def test_invalid_result_status_is_rejected_without_overwriting_track(
    track_repository: TrackRepository,
) -> None:
    """Result status validation happens before touching an existing result."""
    track_repository.upsert_track(catalog_track("v1", 1, status="queued"))

    with pytest.raises(ValueError, match="download_status"):
        track_repository.update_download_result("v1", status="invented")

    track = track_repository.get_track("v1")
    assert track is not None
    assert track.download_status == "queued"


def test_list_subscription_tracks_filters_counts_and_paginates(
    track_repository: TrackRepository,
) -> None:
    """Library browsing filters the joined membership catalog before pagination."""
    track_repository.replace_membership(
        SUB_A,
        [
            catalog_track(
                "first", 1, title="Bright Song", status="downloaded", bitrate_kbps=192
            ),
            catalog_track("second", 2, title="Dim Song", status="failed"),
            catalog_track(
                "third", 3, title="Bright Outro", status="downloaded", bitrate_kbps=96
            ),
        ],
    )

    filtered = track_repository.list_subscription_tracks(
        SUB_A, TrackQuery(q="bright", status="downloaded", quality_below=128)
    )
    page = track_repository.list_subscription_tracks(
        SUB_A, TrackQuery(offset=1, limit=1)
    )

    assert [row.video_id for row in filtered.items] == ["third"]
    assert filtered.total == 1
    assert [row.video_id for row in page.items] == ["second"]
    assert (page.total, page.offset, page.limit) == (3, 1, 1)


def test_list_measured_tracks_newest_first_filters_orders_and_pages(
    track_repository: TrackRepository,
) -> None:
    """The status lookup reads only its requested newest measured DB page."""
    for video_id in ("oldest", "middle", "newest", "unmeasured"):
        track_repository.upsert_track(catalog_track(video_id, 1))
    for video_id, hour in (("oldest", 14), ("middle", 15), ("newest", 16)):
        track_repository.update_download_result(
            video_id,
            status="downloaded",
            output_path=f"Artist/Album/{video_id}.opus",
            measured_at=datetime(2026, 7, 27, hour, tzinfo=UTC),
        )

    first_page = track_repository.list_measured_tracks_newest_first(limit=2)
    second_row = track_repository.list_measured_tracks_newest_first(
        offset=1,
        limit=1,
    )

    assert [track.video_id for track in first_page] == ["newest", "middle"]
    assert [track.video_id for track in second_row] == ["middle"]


def test_catalog_counts_report_global_and_subscription_download_states(
    track_repository: TrackRepository,
) -> None:
    """Status summaries distinguish global canonical rows from playlist members."""
    track_repository.replace_membership(
        SUB_A,
        [
            catalog_track("done", 1, status="downloaded"),
            catalog_track("failed", 2, status="failed"),
        ],
    )
    track_repository.replace_membership(SUB_B, [catalog_track("done", 1)])

    global_counts = track_repository.catalog_counts()
    subscription_counts = track_repository.catalog_counts(SUB_A)

    assert (global_counts.total, global_counts.downloaded, global_counts.failed) == (
        2,
        1,
        1,
    )
    assert (
        subscription_counts.total,
        subscription_counts.downloaded,
        subscription_counts.failed,
    ) == (2, 1, 1)


def test_catalog_migration_upgrades_from_durable_job_head_and_downgrades() -> None:
    """The catalog revision leaves the durable-job head intact in both directions."""
    engine = create_engine("sqlite://")
    migration = cast(
        CatalogMigration,
        import_module("yubal_api.migrations.versions.e7b14a90d2ce_add_track_catalog"),
    )

    with engine.begin() as connection:
        connection.execute(
            text("CREATE TABLE subscriptions (id CHAR(32) NOT NULL PRIMARY KEY)")
        )
        connection.execute(
            text("CREATE TABLE job_fifo_sequences (id INTEGER PRIMARY KEY)")
        )
        connection.execute(text("CREATE TABLE jobs (id VARCHAR NOT NULL PRIMARY KEY)"))
        migration.op = Operations(MigrationContext.configure(connection))
        migration.upgrade()
        tables_after_upgrade = set(inspect(connection).get_table_names())
        membership_constraints = inspect(connection).get_unique_constraints(
            "subscription_tracks"
        )
        membership_foreign_keys = inspect(connection).get_foreign_keys(
            "subscription_tracks"
        )
        with pytest.raises(IntegrityError):
            connection.execute(
                text(
                    "INSERT INTO tracks "
                    "(video_id, title, artist, download_status, updated_at) VALUES "
                    "('invalid', 'Title', 'Artist', 'invented', '2026-07-27 10:00:00')"
                )
            )
        migration.downgrade()
        tables_after_downgrade = set(inspect(connection).get_table_names())

    assert {"tracks", "subscription_tracks"} <= tables_after_upgrade
    assert membership_constraints == []
    assert any(
        foreign_key["constrained_columns"] == ["subscription_id"]
        and foreign_key["options"].get("ondelete") == "CASCADE"
        for foreign_key in membership_foreign_keys
    )
    assert {"jobs", "job_fifo_sequences", "subscriptions"} <= tables_after_downgrade
    assert not {"tracks", "subscription_tracks"} & tables_after_downgrade


def test_application_engine_enforces_catalog_foreign_keys(tmp_path: Path) -> None:
    """Application SQLite connections reject membership rows without parents."""
    engine = create_db_engine(tmp_path / "catalog.db")
    SQLModel.metadata.create_all(engine)

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO subscription_tracks "
                    "(subscription_id, position, video_id, seen_at) VALUES "
                    "('missing', 1, 'missing', '2026-07-27 10:00:00')"
                )
            )


def test_application_schema_rejects_invalid_catalog_status(tmp_path: Path) -> None:
    """SQLModel metadata carries the same finite status constraint as Alembic."""
    engine = create_db_engine(tmp_path / "catalog.db")
    SQLModel.metadata.create_all(engine)

    with pytest.raises(IntegrityError):
        with engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO tracks "
                    "(video_id, title, artist, download_status, updated_at) VALUES "
                    "('invalid', 'Title', 'Artist', 'invented', '2026-07-27 10:00:00')"
                )
            )


def test_subscription_delete_cascades_membership_but_keeps_canonical_track(
    tmp_path: Path,
) -> None:
    """Removing a playlist cannot delete a track that the global catalog owns."""
    engine = create_db_engine(tmp_path / "catalog.db")
    SQLModel.metadata.create_all(engine)
    subscriptions = SubscriptionRepository(engine)
    subscriptions.create(
        Subscription(
            id=SUB_A,
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=cascade",
            name="Cascade playlist",
        )
    )
    repository = TrackRepository(engine)
    repository.replace_membership(SUB_A, [catalog_track("durable", 1)])

    assert subscriptions.delete(SUB_A) is True
    assert repository.list_subscription_tracks(SUB_A).total == 0
    assert repository.get_track("durable") is not None
