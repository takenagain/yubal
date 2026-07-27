"""Tests for durable job persistence."""

from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import inspect
from sqlalchemy.engine import Engine
from yubal import PhaseStats
from yubal_api.db.job_repository import JobRepository
from yubal_api.domain.enums import JobStatus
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


def test_fifo_sequence_metadata_matches_migration_constraint(engine: Engine) -> None:
    """The test-created schema keeps the migration's non-null FIFO invariant."""
    fifo_sequence = next(
        column
        for column in inspect(engine).get_columns("jobs")
        if column["name"] == "fifo_sequence"
    )

    assert fifo_sequence["nullable"] is False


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


def test_recover_interrupted_preserves_fifo_and_terminals(
    job_repository: JobRepository, make_job: Callable[..., Job]
) -> None:
    """Interrupted jobs restart pending while terminal jobs stay terminal."""
    active = make_job(id="active", status=JobStatus.DOWNLOADING)
    pending = make_job(id="pending", status=JobStatus.PENDING)
    cancelled = make_job(id="cancelled", status=JobStatus.CANCELLED)
    for job in (active, pending, cancelled):
        job_repository.create(job)

    recovered = job_repository.recover_interrupted()

    assert [job.id for job in recovered] == ["active", "pending", "cancelled"]
    assert recovered[0].status == JobStatus.PENDING
    assert recovered[2].status == JobStatus.CANCELLED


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
