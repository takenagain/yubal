"""Durable queue tests for individual-track download and replacement intent."""

from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from pydantic import ValidationError
from yubal_api.db.job_repository import JobRepository
from yubal_api.domain.enums import JobMode, JobStatus
from yubal_api.domain.job import Job
from yubal_api.services.job_event_bus import JobEventBus
from yubal_api.services.job_store import JobStore


class RecordingEventBus(JobEventBus):
    """Capture updated events without requiring an SSE subscriber."""

    def __init__(self) -> None:
        super().__init__()
        self.updated: list[Job] = []

    def emit_updated(self, job: Job) -> None:
        self.updated.append(job.model_copy(deep=True))


@pytest.mark.parametrize(
    "video_id",
    ["", " ", "../escape", "with/slash", "with\\backslash", "a?b", "a#b", "a\x00b"],
)
def test_job_rejects_unsafe_track_video_ids(video_id: str) -> None:
    """Only non-empty URL-safe source IDs can become persisted queue intent."""
    with pytest.raises(ValidationError, match="track_video_id"):
        Job(
            id="unsafe",
            url="https://music.youtube.com/watch?v=safe",
            track_video_id=video_id,
        )


def test_job_rejects_replacement_without_track_id() -> None:
    """Replacement intent cannot accidentally target a whole subscription."""
    with pytest.raises(ValidationError, match="replace_existing"):
        Job(
            id="missing-target",
            url="https://music.youtube.com/playlist?list=playlist",
            replace_existing=True,
        )


def test_job_rejects_catalog_mode_for_individual_track() -> None:
    """Metadata-only dispatch is a subscription operation, never a track action."""
    with pytest.raises(ValidationError, match="mode"):
        Job(
            id="catalog-track",
            url="https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
            mode=JobMode.CATALOG,
        )


def test_track_intent_round_trips_without_getattr_fallback(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """Track identity and replacement strength survive process restart."""
    original = make_job(
        id="replace",
        url="https://music.youtube.com/watch?v=video_1",
        subscription_id=UUID(int=1),
        track_video_id="video_1",
        replace_existing=True,
    )

    job_repository.create(original)

    assert job_repository.get(original.id) == original


def test_same_track_deduplicates_globally_across_subscriptions(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """Canonical video identity, not playlist membership, owns track deduplication."""
    first = job_repository.create(
        make_job(
            id="first",
            subscription_id=UUID(int=1),
            track_video_id="same_video",
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="second",
            subscription_id=UUID(int=2),
            track_video_id="same_video",
        ),
        max_jobs=200,
        protected_job_id=None,
    )

    assert result is not None
    assert (result[0].id, result[1], result[2]) == (first.id, False, [])


def test_different_tracks_in_one_subscription_queue_independently(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """Subscription-wide deduplication cannot swallow a different song."""
    subscription_id = UUID(int=3)
    job_repository.create(
        make_job(
            id="first",
            subscription_id=subscription_id,
            track_video_id="video_1",
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="second",
            subscription_id=subscription_id,
            track_video_id="video_2",
        ),
        max_jobs=200,
        protected_job_id=None,
    )

    assert result is not None
    assert result[0].id == "second"
    assert result[1] is True


@pytest.mark.parametrize("playlist_mode", [JobMode.DOWNLOAD, JobMode.CATALOG])
def test_track_and_playlist_jobs_do_not_deduplicate_each_other(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
    playlist_mode: JobMode,
) -> None:
    """A track row and a playlist/catalog row may coexist for one subscription."""
    subscription_id = UUID(int=4)
    track = job_repository.create(
        make_job(
            id="track",
            subscription_id=subscription_id,
            track_video_id="video_1",
        )
    )
    playlist_result = job_repository.create_or_reuse(
        make_job(
            id="playlist",
            subscription_id=subscription_id,
            mode=playlist_mode,
        ),
        max_jobs=200,
        protected_job_id=track.id,
    )

    assert playlist_result is not None
    assert playlist_result[0].id == "playlist"
    assert playlist_result[1] is True

    other_subscription = UUID(int=5)
    playlist = job_repository.create(
        make_job(
            id="playlist-first",
            subscription_id=other_subscription,
            mode=playlist_mode,
        )
    )
    track_result = job_repository.create_or_reuse(
        make_job(
            id="track-second",
            subscription_id=other_subscription,
            track_video_id="video_2",
        ),
        max_jobs=200,
        protected_job_id=playlist.id,
    )

    assert track_result is not None
    assert track_result[0].id == "track-second"
    assert track_result[1] is True


def test_pending_track_promotes_to_replacement_and_never_demotes(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """Stronger replacement intent is committed onto an unclaimed track row."""
    normal = job_repository.create(make_job(id="normal", track_video_id="video_1"))

    promoted = job_repository.create_or_reuse(
        make_job(
            id="replace",
            track_video_id="video_1",
            replace_existing=True,
        ),
        max_jobs=200,
        protected_job_id=None,
    )
    weaker = job_repository.create_or_reuse(
        make_job(id="weaker", track_video_id="video_1"),
        max_jobs=200,
        protected_job_id=None,
    )

    assert promoted is not None and weaker is not None
    assert (promoted[0].id, promoted[0].replace_existing, promoted[1]) == (
        normal.id,
        True,
        False,
    )
    assert weaker[0].id == normal.id
    assert weaker[0].replace_existing is True
    assert job_repository.get(normal.id) == promoted[0]


def test_active_normal_track_gets_one_follow_up_replacement(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """Captured active arguments stay immutable while one stronger row follows."""
    active = job_repository.create(
        make_job(
            id="active",
            track_video_id="video_1",
            status=JobStatus.DOWNLOADING,
        )
    )

    first = job_repository.create_or_reuse(
        make_job(
            id="replacement",
            track_video_id="video_1",
            replace_existing=True,
        ),
        max_jobs=200,
        protected_job_id=active.id,
    )
    repeated = job_repository.create_or_reuse(
        make_job(
            id="repeated",
            track_video_id="video_1",
            replace_existing=True,
        ),
        max_jobs=200,
        protected_job_id=active.id,
    )

    assert first is not None and repeated is not None
    assert first[1] is True
    assert first[0].id != active.id
    assert first[0].replace_existing is True
    assert repeated[0].id == first[0].id
    assert job_repository.get(active.id) == active


def test_active_replacement_covers_weaker_and_equal_requests(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """An in-flight replacement already satisfies every later same-track intent."""
    active = job_repository.create(
        make_job(
            id="active",
            track_video_id="video_1",
            replace_existing=True,
            status=JobStatus.DOWNLOADING,
        )
    )

    for replace_existing in (False, True):
        result = job_repository.create_or_reuse(
            make_job(
                id=f"later-{replace_existing}",
                track_video_id="video_1",
                replace_existing=replace_existing,
            ),
            max_jobs=200,
            protected_job_id=active.id,
        )
        assert result is not None
        assert (result[0].id, result[1]) == (active.id, False)


def test_store_emits_update_after_durable_track_promotion(
    clock: Any,
    id_generator: Any,
    job_repository: JobRepository,
) -> None:
    """SSE observers see a pending normal download become a redownload."""
    events = RecordingEventBus()
    store = JobStore(clock, id_generator, events, job_repository)
    created = store.create(
        "https://music.youtube.com/watch?v=video_1",
        subscription_id=UUID(int=6),
        track_video_id="video_1",
    )
    assert created is not None
    assert store.release_active(created.job.id) is True

    promoted = store.create(
        "https://music.youtube.com/watch?v=video_1",
        subscription_id=UUID(int=6),
        track_video_id="video_1",
        replace_existing=True,
    )

    assert promoted is not None
    assert promoted.deduplicated is True
    assert promoted.job.replace_existing is True
    assert [(event.id, event.replace_existing) for event in events.updated] == [
        (created.job.id, True)
    ]
    persisted = job_repository.get(created.job.id)
    assert persisted is not None and persisted.replace_existing is True


def test_recovery_preserves_track_fifo_and_replacement_intent(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
) -> None:
    """Interrupted direct-track work restarts with the same target and strength."""
    original = job_repository.create(
        make_job(
            id="interrupted",
            track_video_id="video_1",
            replace_existing=True,
            status=JobStatus.DOWNLOADING,
        )
    )

    recovered = job_repository.recover_interrupted()

    assert len(recovered) == 1
    assert recovered[0].id == original.id
    assert recovered[0].status is JobStatus.PENDING
    assert recovered[0].track_video_id == "video_1"
    assert recovered[0].replace_existing is True


def test_track_intent_migration_is_the_only_head_and_reversible(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The new migration upgrades legacy replacement rows and owns its index/FK."""
    from importlib import import_module

    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    from sqlalchemy import create_engine, inspect, text

    jobs_migration = import_module(
        "yubal_api.migrations.versions.c2f9e31a7b44_persist_jobs"
    )
    catalog_migration = import_module(
        "yubal_api.migrations.versions.e7b14a90d2ce_add_track_catalog"
    )
    mode_migration = import_module(
        "yubal_api.migrations.versions.f4a8b1c9d2e3_add_job_mode"
    )
    track_job_migration = import_module(
        "yubal_api.migrations.versions.a8d6c4e2f1b0_add_track_job_intent"
    )
    assert track_job_migration.down_revision == "f4a8b1c9d2e3"

    engine = create_engine(f"sqlite:///{tmp_path / 'track-jobs.db'}")
    with engine.begin() as connection:
        connection.execute(
            text("CREATE TABLE subscriptions (id CHAR(32) NOT NULL PRIMARY KEY)")
        )
        for migration in (jobs_migration, catalog_migration, mode_migration):
            monkeypatch.setattr(
                migration,
                "op",
                Operations(MigrationContext.configure(connection)),
            )
            migration.upgrade()
        connection.execute(
            text(
                "INSERT INTO tracks "
                "(video_id, title, artist, download_status, updated_at) VALUES "
                "('video_1', 'Song', 'Artist', 'unknown', '2026-07-27 12:00:00')"
            )
        )
        connection.execute(
            text(
                "INSERT INTO jobs "
                "(id, fifo_sequence, url, audio_format, no_cache, replace_existing, "
                "source, mode, status, progress, created_at) VALUES "
                "('legacy', 1, 'https://music.youtube.com/playlist?list=old', "
                "'opus', 0, 1, 'manual', 'download', 'pending', 0, "
                "'2026-07-27 12:00:00')"
            )
        )
        monkeypatch.setattr(
            track_job_migration,
            "op",
            Operations(MigrationContext.configure(connection)),
        )
        track_job_migration.upgrade()

        columns = {column["name"] for column in inspect(connection).get_columns("jobs")}
        indexes = inspect(connection).get_indexes("jobs")
        foreign_keys = inspect(connection).get_foreign_keys("jobs")
        normalized = connection.execute(
            text("SELECT replace_existing, track_video_id FROM jobs WHERE id='legacy'")
        ).one()
        connection.execute(
            text(
                "INSERT INTO jobs "
                "(id, fifo_sequence, url, audio_format, no_cache, replace_existing, "
                "track_video_id, source, mode, status, progress, created_at) VALUES "
                "('track', 2, 'https://music.youtube.com/watch?v=video_1', "
                "'opus', 0, 1, 'video_1', 'manual', 'download', 'pending', 0, "
                "'2026-07-27 12:00:00')"
            )
        )

        assert "track_video_id" in columns
        assert normalized == (0, None)
        assert any(index["column_names"] == ["track_video_id"] for index in indexes)
        assert any(
            fk["constrained_columns"] == ["track_video_id"]
            and fk["referred_table"] == "tracks"
            for fk in foreign_keys
        )

        track_job_migration.downgrade()
        assert "track_video_id" not in {
            column["name"] for column in inspect(connection).get_columns("jobs")
        }
