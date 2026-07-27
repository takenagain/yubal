"""Tests for durable job persistence."""

from collections.abc import Callable
from datetime import UTC, datetime
from importlib import import_module
from pathlib import Path
from uuid import UUID

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from pydantic import ValidationError
from pytest import MonkeyPatch
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine
from yubal import PhaseStats
from yubal_api.db.job_repository import JobRepository
from yubal_api.domain.enums import JobMode, JobStatus
from yubal_api.domain.job import ContentInfo, Job


def test_round_trip_preserves_queue_intent(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Persisted jobs retain fields that determine queue execution."""
    original = make_job(
        id="job-1",
        max_items=500,
        no_cache=True,
        subscription_id=UUID("00000000-0000-0000-0000-000000000001"),
    )

    created = job_repository.create(original)

    assert created.fifo_sequence == 1
    assert job_repository.get("job-1") == original


def test_round_trip_preserves_catalog_mode(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Execution mode is durable queue intent, not request-only metadata."""
    original = make_job(id="catalog", mode=JobMode.CATALOG)

    job_repository.create(original)

    assert job_repository.get(original.id) == original


def test_direct_sql_insert_defaults_mode_to_download(engine: Engine) -> None:
    """Rows inserted outside the ORM stay compatible with normal downloads."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO jobs ("
                "id, fifo_sequence, url, audio_format, no_cache, source, status, "
                "progress, created_at"
                ") VALUES ("
                ":id, :fifo_sequence, :url, :audio_format, :no_cache, :source, "
                ":status, :progress, :created_at"
                ")"
            ),
            {
                "id": "direct-mode",
                "fifo_sequence": 1,
                "url": "https://music.youtube.com/playlist?list=direct-mode",
                "audio_format": "opus",
                "no_cache": False,
                "source": "manual",
                "status": "pending",
                "progress": 0.0,
                "created_at": "2026-07-27 12:00:00",
            },
        )

    direct = JobRepository(engine).get("direct-mode")

    assert direct is not None
    assert direct.mode is JobMode.DOWNLOAD


def test_job_rejects_unknown_execution_mode() -> None:
    """Persisted intent is constrained to dispatchable modes at the domain edge."""
    with pytest.raises(ValidationError, match="mode"):
        Job.model_validate(
            {
                "id": "bad-mode",
                "url": "https://music.youtube.com/playlist?list=bad-mode",
                "mode": "not-a-mode",
            }
        )


def test_fifo_sequence_metadata_matches_migration_constraint(engine: Engine) -> None:
    """The test-created schema keeps the migration's non-null FIFO invariant."""
    fifo_sequence = next(
        column
        for column in inspect(engine).get_columns("jobs")
        if column["name"] == "fifo_sequence"
    )

    assert fifo_sequence["nullable"] is False


def test_fifo_allocator_metadata_uses_sqlite_autoincrement(engine: Engine) -> None:
    """The durable allocator table retains sequence history after job pruning."""
    with engine.connect() as connection:
        create_sql = connection.execute(
            text(
                "SELECT sql FROM sqlite_master "
                "WHERE type = 'table' AND name = 'job_fifo_sequences'"
            )
        ).scalar_one()

    assert "AUTOINCREMENT" in create_sql


def test_fifo_sequence_remains_monotonic_after_pruning_highest_terminal_job(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Pruning cannot cause a later job to reuse the highest FIFO sequence."""
    job_repository.create(make_job(id="completed", status=JobStatus.COMPLETED))
    job_repository.create(make_job(id="pending"))
    job_repository.create(make_job(id="cancelled", status=JobStatus.CANCELLED))

    assert job_repository.prune_oldest_terminal(1) == 2

    created = job_repository.create(make_job(id="new"))

    assert created.fifo_sequence == 4


def test_create_or_reuse_prunes_until_queue_is_within_capacity(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Recovery from an overfull database removes every required terminal row."""
    job_repository.create(make_job(id="first", status=JobStatus.COMPLETED))
    job_repository.create(make_job(id="second", status=JobStatus.CANCELLED))
    job_repository.create(make_job(id="pending"))

    result = job_repository.create_or_reuse(
        make_job(id="new"), max_jobs=2, protected_job_id=None
    )

    assert result is not None
    created, inserted, pruned_ids = result
    assert created.id == "new"
    assert inserted is True
    assert pruned_ids == ["first", "second"]
    assert [job.id for job in job_repository.list_ordered()] == ["pending", "new"]


def test_catalog_request_reuses_existing_download_even_after_older_catalog(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Catalog intent always yields to a stronger nonterminal download."""
    subscription_id = UUID(int=301)
    job_repository.create(
        make_job(
            id="active-catalog",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
            status=JobStatus.FETCHING_INFO,
        )
    )
    download = job_repository.create(
        make_job(
            id="follow-up-download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="new-catalog",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
        ),
        max_jobs=200,
        protected_job_id="active-catalog",
    )

    assert result is not None
    reused, inserted, pruned = result
    assert (reused.id, reused.mode, inserted, pruned) == (
        download.id,
        JobMode.DOWNLOAD,
        False,
        [],
    )


@pytest.mark.parametrize(
    ("catalog_no_cache", "download_no_cache"),
    [(False, True), (True, False)],
)
def test_unclaimed_pending_catalog_promotes_to_download_and_keeps_strong_cache_intent(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
    catalog_no_cache: bool,
    download_no_cache: bool,
) -> None:
    """A queued catalog row is atomically upgraded rather than hiding a download."""
    subscription_id = UUID(int=302)
    catalog = job_repository.create(
        make_job(
            id="pending-catalog",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
            no_cache=catalog_no_cache,
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="requested-download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=download_no_cache,
        ),
        max_jobs=200,
        protected_job_id=None,
    )

    assert result is not None
    promoted, inserted, pruned = result
    assert (promoted.id, promoted.mode, promoted.no_cache, inserted, pruned) == (
        catalog.id,
        JobMode.DOWNLOAD,
        catalog_no_cache or download_no_cache,
        False,
        [],
    )
    assert job_repository.get(catalog.id) == promoted


def test_protected_download_gets_one_forced_refresh_follow_up(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """A running worker cannot consume cache intent captured after it started."""
    subscription_id = UUID(int=304)
    download = job_repository.create(
        make_job(
            id="download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=False,
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="forced-download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=True,
        ),
        max_jobs=200,
        protected_job_id=download.id,
    )

    assert result is not None
    follow_up, inserted, pruned = result
    assert (follow_up.mode, follow_up.no_cache, inserted, pruned) == (
        JobMode.DOWNLOAD,
        True,
        True,
        [],
    )
    assert follow_up.id != download.id
    repeated = job_repository.create_or_reuse(
        make_job(
            id="repeated-forced-download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=True,
        ),
        max_jobs=200,
        protected_job_id=download.id,
    )
    assert repeated is not None
    assert repeated[0].id == follow_up.id
    assert repeated[1] is False
    assert [job.id for job in job_repository.list_ordered()] == [
        download.id,
        follow_up.id,
    ]


def test_ordinary_download_may_reuse_protected_download(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """An active download already satisfies a later ordinary download request."""
    subscription_id = UUID(int=305)
    download = job_repository.create(
        make_job(
            id="download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=False,
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="ordinary-download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=False,
        ),
        max_jobs=200,
        protected_job_id=download.id,
    )

    assert result is not None
    assert result[0].id == download.id
    assert result[1] is False


def test_pending_download_promotes_to_forced_refresh_behind_active_work(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """A queued follow-up absorbs stronger cache intent without multiplying rows."""
    subscription_id = UUID(int=306)
    active = job_repository.create(
        make_job(
            id="active",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=False,
        )
    )
    pending = job_repository.create(
        make_job(
            id="pending",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=False,
        )
    )

    result = job_repository.create_or_reuse(
        make_job(
            id="forced",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=True,
        ),
        max_jobs=200,
        protected_job_id=active.id,
    )

    assert result is not None
    assert (result[0].id, result[0].no_cache, result[1]) == (
        pending.id,
        True,
        False,
    )


@pytest.mark.parametrize(
    ("status", "protected_job_id"),
    [
        (JobStatus.PENDING, "catalog"),
        (JobStatus.FETCHING_INFO, "catalog"),
    ],
)
def test_claimed_or_active_catalog_gets_one_durable_follow_up_download(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
    status: JobStatus,
    protected_job_id: str,
) -> None:
    """An in-flight catalog cannot consume or multiply stronger download intent."""
    subscription_id = UUID(int=303)
    catalog = job_repository.create(
        make_job(
            id="catalog",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
            status=status,
        )
    )
    first = job_repository.create_or_reuse(
        make_job(
            id="download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            no_cache=True,
        ),
        max_jobs=200,
        protected_job_id=protected_job_id,
    )
    assert first is not None
    follow_up, inserted, _pruned = first
    repeated = job_repository.create_or_reuse(
        make_job(
            id="repeated-download",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
        ),
        max_jobs=200,
        protected_job_id=protected_job_id,
    )
    later_catalog = job_repository.create_or_reuse(
        make_job(
            id="later-catalog",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
        ),
        max_jobs=200,
        protected_job_id=protected_job_id,
    )

    assert inserted is True
    assert follow_up.mode is JobMode.DOWNLOAD
    assert follow_up.no_cache is True
    assert repeated is not None and repeated[0].id == follow_up.id
    assert later_catalog is not None and later_catalog[0].id == follow_up.id
    assert [job.id for job in job_repository.list_ordered()] == [
        catalog.id,
        follow_up.id,
    ]


def test_create_or_reuse_rolls_back_pruning_when_active_job_is_protected(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """An unavailable capacity slot cannot commit a partial terminal prune."""
    job_repository.create(make_job(id="removable", status=JobStatus.COMPLETED))
    job_repository.create(make_job(id="active", status=JobStatus.COMPLETED))

    result = job_repository.create_or_reuse(
        make_job(id="new"), max_jobs=1, protected_job_id="active"
    )

    assert result is None
    assert [job.id for job in job_repository.list_ordered()] == [
        "removable",
        "active",
    ]


def test_delete_finished_excludes_the_active_cleanup_job(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """A terminal active job remains durable until its worker releases it."""
    job_repository.create(make_job(id="active", status=JobStatus.COMPLETED))
    job_repository.create(make_job(id="old", status=JobStatus.FAILED))

    deleted = job_repository.delete_finished(protected_job_id="active")

    assert deleted == ["old"]
    assert [job.id for job in job_repository.list_ordered()] == ["active"]


def test_direct_sql_insert_defaults_replace_existing_to_false(engine: Engine) -> None:
    """The database, rather than the ORM, defaults replace_existing to false."""
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO jobs ("
                "id, fifo_sequence, url, audio_format, no_cache, source, status, "
                "progress, created_at"
                ") VALUES ("
                ":id, :fifo_sequence, :url, :audio_format, :no_cache, :source, "
                ":status, :progress, :created_at"
                ")"
            ),
            {
                "id": "direct-sql",
                "fifo_sequence": 1,
                "url": "https://music.youtube.com/playlist?list=direct",
                "audio_format": "opus",
                "no_cache": False,
                "source": "manual",
                "status": "pending",
                "progress": 0.0,
                "created_at": "2026-07-27 12:00:00",
            },
        )
        replace_existing = connection.execute(
            text("SELECT replace_existing FROM jobs WHERE id = 'direct-sql'")
        ).scalar_one()

    assert bool(replace_existing) is False


def test_migration_creates_durable_allocator_and_server_default(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    make_job: Callable[..., Job],
) -> None:
    """The Alembic schema retains FIFO allocation after pruning and restart."""
    database_url = f"sqlite:///{tmp_path / 'jobs.db'}"
    engine = create_engine(database_url)
    migration = import_module("yubal_api.migrations.versions.c2f9e31a7b44_persist_jobs")
    catalog_migration = import_module(
        "yubal_api.migrations.versions.e7b14a90d2ce_add_track_catalog"
    )
    mode_migration = import_module(
        "yubal_api.migrations.versions.f4a8b1c9d2e3_add_job_mode"
    )
    track_job_migration = import_module(
        "yubal_api.migrations.versions.a8d6c4e2f1b0_add_track_job_intent"
    )

    with engine.begin() as connection:
        connection.execute(
            text("CREATE TABLE subscriptions (id CHAR(32) NOT NULL PRIMARY KEY)")
        )
        monkeypatch.setattr(
            migration,
            "op",
            Operations(MigrationContext.configure(connection)),
        )
        migration.upgrade()
        allocator_sql = connection.execute(
            text(
                "SELECT sql FROM sqlite_master "
                "WHERE type = 'table' AND name = 'job_fifo_sequences'"
            )
        ).scalar_one()
        connection.execute(
            text(
                "INSERT INTO jobs ("
                "id, fifo_sequence, url, audio_format, no_cache, source, status, "
                "progress, created_at"
                ") VALUES ("
                ":id, :fifo_sequence, :url, :audio_format, :no_cache, :source, "
                ":status, :progress, :created_at"
                ")"
            ),
            {
                "id": "direct-migration",
                "fifo_sequence": 999,
                "url": "https://music.youtube.com/playlist?list=migration",
                "audio_format": "opus",
                "no_cache": False,
                "source": "manual",
                "status": "completed",
                "progress": 1.0,
                "created_at": "2026-07-27 12:00:00",
            },
        )
        replace_existing = connection.execute(
            text("SELECT replace_existing FROM jobs WHERE id = 'direct-migration'")
        ).scalar_one()
        for current_migration in (
            catalog_migration,
            mode_migration,
            track_job_migration,
        ):
            monkeypatch.setattr(
                current_migration,
                "op",
                Operations(MigrationContext.configure(connection)),
            )
            current_migration.upgrade()

    assert "AUTOINCREMENT" in allocator_sql
    assert bool(replace_existing) is False

    repository = JobRepository(engine)
    first = repository.create(make_job(id="first", status=JobStatus.COMPLETED))
    assert first.fifo_sequence == 1
    assert repository.prune_oldest_terminal(0) == 2
    engine.dispose()

    reopened = JobRepository(create_engine(database_url))
    second = reopened.create(make_job(id="second"))

    assert second.fifo_sequence == 2


def test_job_mode_migration_defaults_existing_rows_and_reverses(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Upgrading the current catalog head keeps every old job dispatchable."""
    engine = create_engine(f"sqlite:///{tmp_path / 'job-mode.db'}")
    jobs_migration = import_module(
        "yubal_api.migrations.versions.c2f9e31a7b44_persist_jobs"
    )
    catalog_migration = import_module(
        "yubal_api.migrations.versions.e7b14a90d2ce_add_track_catalog"
    )
    mode_migration = import_module(
        "yubal_api.migrations.versions.f4a8b1c9d2e3_add_job_mode"
    )

    with engine.begin() as connection:
        connection.execute(
            text("CREATE TABLE subscriptions (id CHAR(32) NOT NULL PRIMARY KEY)")
        )
        for migration in (jobs_migration, catalog_migration):
            monkeypatch.setattr(
                migration,
                "op",
                Operations(MigrationContext.configure(connection)),
            )
            migration.upgrade()
        connection.execute(
            text(
                "INSERT INTO jobs (id, fifo_sequence, url, audio_format, no_cache, "
                "source, status, progress, created_at) VALUES "
                "('old-job', 1, 'https://music.youtube.com/playlist?list=old', "
                "'opus', 0, 'manual', 'pending', 0, '2026-07-27 12:00:00')"
            )
        )
        monkeypatch.setattr(
            mode_migration,
            "op",
            Operations(MigrationContext.configure(connection)),
        )
        mode_migration.upgrade()
        modes = connection.execute(text("SELECT mode FROM jobs")).scalars().all()
        connection.execute(
            text(
                "INSERT INTO jobs (id, fifo_sequence, url, audio_format, no_cache, "
                "source, status, progress, created_at) VALUES "
                "('direct-job', 2, 'https://music.youtube.com/playlist?list=direct', "
                "'opus', 0, 'manual', 'pending', 0, '2026-07-27 12:00:00')"
            )
        )
        direct_mode = connection.execute(
            text("SELECT mode FROM jobs WHERE id = 'direct-job'")
        ).scalar_one()
        mode_migration.downgrade()

        assert modes == ["download"]
        assert direct_mode == "download"
        assert "mode" not in {
            column["name"] for column in inspect(connection).get_columns("jobs")
        }


def test_round_trip_preserves_nested_pydantic_values(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Nested Pydantic models are restored from JSON columns."""
    original = make_job(
        content_info=ContentInfo(title="Title", artist="Artist", year=2026),
        download_stats=PhaseStats(success=8, failed=1, skipped_by_reason={}),
    )

    job_repository.create(original)

    assert job_repository.get(original.id) == original


def test_list_ordered_returns_jobs_in_fifo_sequence(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Jobs are returned in the order they were persisted."""
    for job_id in ("first", "second", "third"):
        job_repository.create(make_job(id=job_id))

    assert [job.id for job in job_repository.list_ordered()] == [
        "first",
        "second",
        "third",
    ]


def test_save_replaces_persisted_job_state(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Saving a job makes its latest state available to later readers."""
    job = make_job(id="job-1")
    job_repository.create(job)
    job.status = JobStatus.COMPLETED
    job.progress = 1.0

    assert job_repository.save(job) == job
    assert job_repository.get(job.id) == job


def test_round_trip_preserves_utc_lifecycle_timestamps(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """SQLite timestamp storage retains the domain model's UTC timestamps."""
    job = make_job(id="job-1")
    job.created_at = datetime(2026, 7, 27, 12, 0, tzinfo=UTC)
    job.started_at = datetime(2026, 7, 27, 12, 1, tzinfo=UTC)
    job.completed_at = datetime(2026, 7, 27, 12, 2, tzinfo=UTC)

    job_repository.create(job)

    assert job_repository.get(job.id) == job


def test_delete_removes_existing_job_and_reports_missing_job(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Deletion reports whether a matching persisted job existed."""
    job_repository.create(make_job(id="job-1"))

    assert job_repository.delete("job-1") is True
    assert job_repository.get("job-1") is None
    assert job_repository.delete("missing") is False


@pytest.mark.parametrize(
    "status",
    [
        JobStatus.FETCHING_INFO,
        JobStatus.DOWNLOADING,
        JobStatus.IMPORTING,
    ],
)
def test_recover_interrupted_resets_every_persisted_interrupted_status(
    job_repository: JobRepository,
    make_job: Callable[..., Job],
    status: JobStatus,
) -> None:
    """Every persisted interrupted state restarts as a fresh pending job."""
    active = make_job(id="active", status=status, progress=0.75)
    active.completed_at = datetime(2026, 7, 27, 12, 0, tzinfo=UTC)
    job_repository.create(active)

    recovered = job_repository.recover_interrupted()

    assert recovered[0].status == JobStatus.PENDING
    assert recovered[0].progress == 0.0
    assert recovered[0].completed_at is None


@pytest.mark.parametrize(
    "status",
    [JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED],
)
def test_recover_interrupted_preserves_completed_and_failed_jobs(
    job_repository: JobRepository, make_job: Callable[..., Job], status: JobStatus
) -> None:
    """Recovery leaves terminal jobs untouched."""
    terminal = make_job(id="terminal", status=status, progress=1.0)
    job_repository.create(terminal)

    recovered = job_repository.recover_interrupted()

    assert recovered == [terminal]


def test_find_nonterminal_subscription_returns_its_oldest_open_job(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Subscription de-duplication finds the first still-open job in FIFO order."""
    subscription_id = UUID("00000000-0000-0000-0000-000000000001")
    job_repository.create(
        make_job(
            id="finished", subscription_id=subscription_id, status=JobStatus.COMPLETED
        )
    )
    expected = make_job(id="open", subscription_id=subscription_id)
    job_repository.create(expected)

    assert job_repository.find_nonterminal_subscription(subscription_id) == expected
    assert job_repository.find_nonterminal_subscription(UUID(int=2)) is None


def test_prune_oldest_terminal_reduces_total_count_to_target(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Pruning removes terminal jobs oldest first until the target count remains."""
    job_repository.create(make_job(id="completed", status=JobStatus.COMPLETED))
    job_repository.create(make_job(id="pending"))
    job_repository.create(make_job(id="cancelled", status=JobStatus.CANCELLED))

    assert job_repository.prune_oldest_terminal(1) == 2
    assert [job.id for job in job_repository.list_ordered()] == ["pending"]
