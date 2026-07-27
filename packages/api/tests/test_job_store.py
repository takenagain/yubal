"""Comprehensive tests for JobStore."""

import threading
from typing import Any
from uuid import UUID

import pytest
from yubal import AudioCodec, PhaseStats
from yubal_api.db.job_repository import JobRepository
from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import ContentInfo
from yubal_api.services.job_event_bus import JobEventBus
from yubal_api.services.job_store import JobStore, PersistenceError

# =============================================================================
# Fixtures
# =============================================================================


class RecordingJobEventBus(JobEventBus):
    """Record emitted events without requiring an SSE subscriber."""

    def __init__(self) -> None:
        super().__init__()
        self.events: list[tuple[str, str | int]] = []

    def emit_created(self, job: Any) -> None:
        self.events.append(("created", job.id))

    def emit_updated(self, job: Any) -> None:
        self.events.append(("updated", job.id))

    def emit_deleted(self, job_id: str) -> None:
        self.events.append(("deleted", job_id))

    def emit_cleared(self, count: int) -> None:
        self.events.append(("cleared", count))


@pytest.fixture
def event_bus() -> RecordingJobEventBus:
    """Provide an event bus that retains event ordering for assertions."""
    return RecordingJobEventBus()


@pytest.fixture
def store(
    clock: Any,
    id_generator: Any,
    event_bus: RecordingJobEventBus,
    job_repository: JobRepository,
) -> JobStore:
    """Provide a configured JobStore instance."""
    return JobStore(
        clock=clock,
        id_generator=id_generator,
        event_bus=event_bus,
        repository=job_repository,
    )


@pytest.fixture
def sample_content_info() -> ContentInfo:
    """Provide sample content info for tests."""
    return ContentInfo(
        title="Test Album",
        artist="Test Artist",
        year=2024,
        track_count=10,
        playlist_id="PLtest123",
        url="https://music.youtube.com/playlist?list=PLtest123",
    )


@pytest.fixture
def sample_download_stats() -> PhaseStats:
    """Provide sample download stats for tests."""
    return PhaseStats(success=8, failed=1, skipped_by_reason={})


class FailingCreateRepository:
    """Repository fake that fails before any job can be committed."""

    def list_ordered(self) -> list[Any]:
        return []

    def create_or_reuse(
        self,
        job: Any,
        *,
        max_jobs: int,
        protected_job_id: str | None,
    ) -> Any:
        del job, max_jobs, protected_job_id
        raise OSError("simulated SQLite write failure")


# =============================================================================
# Test Class: Durable persistence boundary
# =============================================================================


class TestDurability:
    """The committed repository state must precede observable queue changes."""

    def test_create_commits_before_event(
        self,
        clock: Any,
        id_generator: Any,
        event_bus: RecordingJobEventBus,
        job_repository: JobRepository,
    ) -> None:
        """Created events are emitted only after the row is committed."""

        class CommitCheckingEventBus(RecordingJobEventBus):
            def emit_created(self, job: Any) -> None:
                assert job_repository.get(job.id) is not None
                super().emit_created(job)

        checking_bus = CommitCheckingEventBus()
        job_store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=checking_bus,
            repository=job_repository,
        )

        created = job_store.create("https://music.youtube.com/playlist?list=PLtest")
        assert created is not None
        job = created.job
        should_start = created.should_start

        assert should_start is True
        assert job_repository.get(job.id) is not None
        assert checking_bus.events == [("created", job.id)]
        assert event_bus.events == []

    def test_subscription_deduplication_is_shared_by_download_and_catalog_modes(
        self, store: JobStore
    ) -> None:
        """A catalog refresh cannot overlap any media job for its subscription."""
        subscription_id = UUID(int=91)
        download = store.create(
            "https://music.youtube.com/playlist?list=91",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
        )
        catalog = store.create(
            "https://music.youtube.com/playlist?list=91",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
        )

        assert download is not None
        assert catalog is not None
        assert catalog.deduplicated is True
        assert catalog.job.id == download.job.id
        assert catalog.job.mode is JobMode.DOWNLOAD

    def test_unclaimed_catalog_is_promoted_to_download_in_memory_and_database(
        self,
        store: JobStore,
        job_repository: JobRepository,
        event_bus: RecordingJobEventBus,
    ) -> None:
        """A queued catalog row becomes the one stronger download job atomically."""
        active = store.create("https://music.youtube.com/playlist?list=other")
        assert active is not None
        subscription_id = UUID(int=401)
        catalog = store.create(
            "https://music.youtube.com/playlist?list=401",
            subscription_id=subscription_id,
            no_cache=True,
            mode=JobMode.CATALOG,
        )
        assert catalog is not None
        event_bus.events.clear()

        download = store.create(
            "https://music.youtube.com/playlist?list=401",
            subscription_id=subscription_id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )

        assert download is not None
        assert download.deduplicated is True
        assert download.job.id == catalog.job.id
        assert download.job.mode is JobMode.DOWNLOAD
        assert download.job.no_cache is True
        assert store.get(catalog.job.id) is download.job
        assert job_repository.get(catalog.job.id) == download.job
        assert event_bus.events == [("updated", catalog.job.id)]

    def test_active_catalog_queues_and_reuses_one_follow_up_download(
        self, store: JobStore
    ) -> None:
        """A claimed catalog stays serial while stronger work survives behind it."""
        subscription_id = UUID(int=402)
        catalog = store.create(
            "https://music.youtube.com/playlist?list=402",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
        )
        assert catalog is not None and catalog.should_start is True

        download = store.create(
            "https://music.youtube.com/playlist?list=402",
            subscription_id=subscription_id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )
        repeated_download = store.create(
            "https://music.youtube.com/playlist?list=402",
            subscription_id=subscription_id,
            no_cache=True,
            mode=JobMode.DOWNLOAD,
        )
        repeated_catalog = store.create(
            "https://music.youtube.com/playlist?list=402",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
        )

        assert download is not None
        assert download.should_start is False
        assert download.deduplicated is False
        assert download.job.id != catalog.job.id
        assert download.job.mode is JobMode.DOWNLOAD
        assert repeated_download is not None
        assert repeated_download.job.no_cache is True
        assert repeated_download.job.id == download.job.id
        assert repeated_download.deduplicated is True
        assert repeated_catalog is not None
        assert repeated_catalog.job.id == download.job.id
        assert repeated_catalog.deduplicated is True

    def test_active_download_reuses_ordinary_but_queues_one_forced_refresh(
        self, store: JobStore
    ) -> None:
        """Captured cache intent distinguishes reuse from a durable follow-up."""
        subscription_id = UUID(int=404)
        active = store.create(
            "https://music.youtube.com/playlist?list=404",
            subscription_id=subscription_id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )
        ordinary = store.create(
            "https://music.youtube.com/playlist?list=404",
            subscription_id=subscription_id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )
        forced = store.create(
            "https://music.youtube.com/playlist?list=404",
            subscription_id=subscription_id,
            no_cache=True,
            mode=JobMode.DOWNLOAD,
        )
        repeated = store.create(
            "https://music.youtube.com/playlist?list=404",
            subscription_id=subscription_id,
            no_cache=True,
            mode=JobMode.DOWNLOAD,
        )

        assert active is not None
        assert ordinary is not None and ordinary.job.id == active.job.id
        assert forced is not None and forced.job.id != active.job.id
        assert forced.should_start is False
        assert forced.job.no_cache is True
        assert repeated is not None and repeated.job.id == forced.job.id
        assert repeated.deduplicated is True
        assert [(job.id, job.no_cache) for job in store.get_all()] == [
            (active.job.id, False),
            (forced.job.id, True),
        ]

    def test_failed_persistence_emits_nothing_and_keeps_memory_empty(
        self, clock: Any, id_generator: Any, event_bus: RecordingJobEventBus
    ) -> None:
        """A failed insert cannot become a memory-only job or SSE event."""
        job_store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=event_bus,
            repository=FailingCreateRepository(),
        )

        with pytest.raises(PersistenceError):
            job_store.create("https://music.youtube.com/playlist?list=PLtest")

        assert job_store.get_all() == []
        assert event_bus.events == []

    def test_failed_transition_emits_nothing_and_keeps_memory_unchanged(
        self,
        store: JobStore,
        job_repository: JobRepository,
        event_bus: RecordingJobEventBus,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A failed update cannot leak a changed in-memory job."""
        created = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert created is not None
        job = created.job
        event_bus.events.clear()

        def fail_save(_job: Any) -> None:
            raise OSError("simulated SQLite write failure")

        monkeypatch.setattr(job_repository, "save", fail_save)

        with pytest.raises(PersistenceError):
            store.transition(job.id, JobStatus.DOWNLOADING, progress=0.5)

        unchanged = store.get(job.id)
        assert unchanged is job
        assert unchanged.status == JobStatus.PENDING
        assert unchanged.progress == 0.0
        assert event_bus.events == []

    def test_failed_cancel_or_delete_emits_nothing_and_keeps_memory_unchanged(
        self,
        store: JobStore,
        job_repository: JobRepository,
        event_bus: RecordingJobEventBus,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Cancellation and deletion cannot leave database and memory divergent."""
        created = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert created is not None
        job = created.job
        event_bus.events.clear()

        def fail_save(_job: Any) -> None:
            raise OSError("simulated SQLite write failure")

        monkeypatch.setattr(job_repository, "save", fail_save)
        with pytest.raises(PersistenceError):
            store.cancel(job.id)
        assert store.get(job.id) == job
        assert event_bus.events == []

        monkeypatch.undo()
        store.transition(job.id, JobStatus.COMPLETED)
        assert store.release_active(job.id) is True
        event_bus.events.clear()

        def fail_delete(_job_id: str) -> None:
            raise OSError("simulated SQLite write failure")

        monkeypatch.setattr(job_repository, "delete", fail_delete)
        with pytest.raises(PersistenceError):
            store.delete(job.id)
        assert store.get(job.id) is not None
        assert event_bus.events == []

    def test_failed_clear_emits_nothing_and_keeps_all_terminal_jobs(
        self,
        store: JobStore,
        job_repository: JobRepository,
        event_bus: RecordingJobEventBus,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The single clear transaction cannot partially clear the queue."""
        one = store.create("https://music.youtube.com/playlist?list=PL1")
        two = store.create("https://music.youtube.com/playlist?list=PL2")
        assert one is not None and two is not None
        store.transition(one.job.id, JobStatus.COMPLETED)
        store.transition(two.job.id, JobStatus.FAILED)
        event_bus.events.clear()

        def fail_clear(*, protected_job_id: str | None) -> list[str]:
            assert protected_job_id == one.job.id
            raise OSError("simulated SQLite write failure")

        monkeypatch.setattr(job_repository, "delete_finished", fail_clear)
        with pytest.raises(PersistenceError) as error:
            store.clear_finished()

        assert isinstance(error.value.__cause__, OSError)
        assert [job.id for job in store.get_all()] == [one.job.id, two.job.id]
        assert event_bus.events == []

    def test_active_terminal_job_is_not_deleted_or_cleared_until_release(
        self,
        store: JobStore,
        job_repository: JobRepository,
        event_bus: RecordingJobEventBus,
    ) -> None:
        """Executor cleanup retains the active row despite its terminal state."""
        created = store.create("https://music.youtube.com/playlist?list=PLactive")
        assert created is not None
        job = created.job
        store.transition(job.id, JobStatus.COMPLETED)
        event_bus.events.clear()

        assert store.delete(job.id) is False
        assert store.clear_finished() == 0
        assert job_repository.get(job.id) is not None
        assert store.get(job.id) is job
        assert event_bus.events == []

        assert store.release_active(job.id) is True
        assert store.clear_finished() == 1
        assert job_repository.get(job.id) is None
        assert event_bus.events == [("cleared", 1)]

    def test_transition_and_cancel_keep_the_created_job_object_identity(
        self, store: JobStore
    ) -> None:
        """Callers holding a job reference observe committed updates in place."""
        created = store.create("https://music.youtube.com/playlist?list=PLidentity")
        assert created is not None
        job = created.job

        updated = store.transition(job.id, JobStatus.DOWNLOADING, progress=0.5)
        assert updated is job
        assert store.get(job.id) is job
        assert job.status == JobStatus.DOWNLOADING
        assert job.progress == 0.5

        assert store.cancel(job.id) is True
        assert store.get(job.id) is job
        assert job.status == JobStatus.CANCELLED

    def test_mutation_events_observe_the_already_committed_repository_state(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
    ) -> None:
        """Every event callback sees its corresponding committed database state."""

        class CommitCheckingEventBus(RecordingJobEventBus):
            def emit_updated(self, job: Any) -> None:
                assert job_repository.get(job.id) == job
                super().emit_updated(job)

            def emit_deleted(self, job_id: str) -> None:
                assert job_repository.get(job_id) is None
                super().emit_deleted(job_id)

            def emit_cleared(self, count: int) -> None:
                assert job_repository.list_ordered() == []
                super().emit_cleared(count)

        checking_bus = CommitCheckingEventBus()
        job_store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=checking_bus,
            repository=job_repository,
        )
        first = job_store.create("https://music.youtube.com/playlist?list=PL1")
        assert first is not None
        job_store.transition(first.job.id, JobStatus.COMPLETED)
        assert job_store.release_active(first.job.id) is True
        assert job_store.delete(first.job.id) is True

        second = job_store.create("https://music.youtube.com/playlist?list=PL2")
        assert second is not None
        assert job_store.cancel(second.job.id) is True
        assert job_store.release_active(second.job.id) is True
        assert job_store.clear_finished() == 1

    def test_duplicate_nonterminal_subscription_returns_existing(
        self, store: JobStore, job_repository: JobRepository
    ) -> None:
        """Repeated subscription syncs reuse their existing durable job."""
        subscription_id = UUID("00000000-0000-0000-0000-000000000001")
        first = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            subscription_id=subscription_id,
        )
        second = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            subscription_id=subscription_id,
        )

        assert first is not None
        assert second is not None
        assert second.job.id == first.job.id
        assert second.should_start is False
        assert first.deduplicated is False
        assert second.deduplicated is True
        assert [job.id for job in job_repository.list_ordered()] == [first.job.id]

    def test_queued_new_subscription_is_not_deduplicated(self, store: JobStore) -> None:
        """The inactive worker slot alone must not be mistaken for reuse."""
        first = store.create(
            "https://music.youtube.com/playlist?list=first",
            subscription_id=UUID("00000000-0000-0000-0000-000000000001"),
        )
        second = store.create(
            "https://music.youtube.com/playlist?list=second",
            subscription_id=UUID("00000000-0000-0000-0000-000000000002"),
        )

        assert first is not None
        assert second is not None
        assert second.should_start is False
        assert second.deduplicated is False

    def test_all_mutations_persist_before_their_events(
        self,
        store: JobStore,
        job_repository: JobRepository,
        event_bus: RecordingJobEventBus,
    ) -> None:
        """Transition, cancellation, deletion, and clear all commit first."""
        created = store.create("https://music.youtube.com/playlist?list=PL1")
        assert created is not None
        job = created.job

        event_bus.events.clear()
        updated = store.transition(job.id, JobStatus.COMPLETED)
        assert updated is not None
        assert job_repository.get(job.id) == updated
        assert event_bus.events == [("updated", job.id)]

        event_bus.events.clear()
        assert store.release_active(job.id) is True
        assert store.delete(job.id) is True
        assert job_repository.get(job.id) is None
        assert event_bus.events == [("deleted", job.id)]

        one = store.create("https://music.youtube.com/playlist?list=PL2")
        two = store.create("https://music.youtube.com/playlist?list=PL3")
        assert one is not None and two is not None
        assert store.cancel(one.job.id) is True
        assert store.release_active(one.job.id) is True
        store.transition(two.job.id, JobStatus.FAILED)
        event_bus.events.clear()

        assert store.clear_finished() == 2
        assert job_repository.get(one.job.id) is None
        assert job_repository.get(two.job.id) is None
        assert event_bus.events == [("cleared", 2)]

    def test_recover_normalizes_interrupted_jobs_in_fifo_order(
        self,
        clock: Any,
        id_generator: Any,
        event_bus: RecordingJobEventBus,
        job_repository: JobRepository,
    ) -> None:
        """Recovery restores interrupted jobs without reviving terminal ones."""
        first = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=event_bus,
            repository=job_repository,
        )
        active = first.create("https://music.youtube.com/playlist?list=PL1")
        pending = first.create("https://music.youtube.com/playlist?list=PL2")
        cancelled = first.create("https://music.youtube.com/playlist?list=PL3")
        assert active is not None and pending is not None and cancelled is not None
        first.transition(active.job.id, JobStatus.DOWNLOADING, progress=0.7)
        first.cancel(cancelled.job.id)

        restarted = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=event_bus,
            repository=job_repository,
        )
        recovered = restarted.recover()

        assert [job.id for job in recovered] == [
            active.job.id,
            pending.job.id,
            cancelled.job.id,
        ]
        assert recovered[0].status == JobStatus.PENDING
        assert recovered[0].progress == 0.0
        assert recovered[2].status == JobStatus.CANCELLED
        assert restarted.pop_next_pending() == recovered[0]

    def test_recovery_keeps_catalog_then_follow_up_download_serial(
        self,
        clock: Any,
        id_generator: Any,
        event_bus: RecordingJobEventBus,
        job_repository: JobRepository,
    ) -> None:
        """Restart preserves both an interrupted catalog and its stronger successor."""
        subscription_id = UUID(int=403)
        first = JobStore(clock, id_generator, event_bus, job_repository)
        catalog = first.create(
            "https://music.youtube.com/playlist?list=403",
            subscription_id=subscription_id,
            mode=JobMode.CATALOG,
        )
        download = first.create(
            "https://music.youtube.com/playlist?list=403",
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
        )
        assert catalog is not None and download is not None
        first.transition(catalog.job.id, JobStatus.FETCHING_INFO)

        restarted = JobStore(clock, id_generator, event_bus, job_repository)
        recovered = restarted.recover()

        assert [(job.id, job.mode, job.status) for job in recovered] == [
            (catalog.job.id, JobMode.CATALOG, JobStatus.PENDING),
            (download.job.id, JobMode.DOWNLOAD, JobStatus.PENDING),
        ]
        assert restarted.pop_next_pending() == recovered[0]
        restarted.transition(recovered[0].id, JobStatus.COMPLETED)
        assert restarted.release_active(recovered[0].id) is True
        assert restarted.pop_next_pending() == recovered[1]


# =============================================================================
# Test Class: Job Lifecycle
# =============================================================================


class TestJobLifecycle:
    """Tests for basic job lifecycle operations: create, get, get_all, delete."""

    def test_create_returns_job_with_correct_fields(
        self, store: JobStore, id_generator: Any
    ) -> None:
        """Created job should have all expected default fields."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        assert job.id == "job-0001"
        assert job.url == "https://music.youtube.com/playlist?list=PLtest"
        assert job.audio_format == AudioCodec.OPUS
        assert job.max_items is None
        assert job.no_cache is False
        assert job.status == JobStatus.PENDING
        assert job.progress == 0.0
        assert job.content_info is None
        assert job.download_stats is None
        assert job.started_at is None
        assert job.completed_at is None

    def test_create_with_custom_audio_format(self, store: JobStore) -> None:
        """Created job should respect custom audio format."""
        result = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            audio_format=AudioCodec.MP3,
        )
        assert result is not None
        job = result.job
        assert job.audio_format == AudioCodec.MP3

    def test_create_with_max_items(self, store: JobStore) -> None:
        """Created job should respect max_items parameter."""
        result = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            max_items=5,
        )
        assert result is not None
        job = result.job
        assert job.max_items == 5

    def test_create_with_no_cache(self, store: JobStore) -> None:
        """Created job should retain the metadata cache override."""
        result = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            no_cache=True,
        )
        assert result is not None
        job = result.job
        assert job.no_cache is True

    def test_create_defaults_to_manual_source(self, store: JobStore) -> None:
        """Created job should default to MANUAL source when not specified."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job
        assert job.source == JobSource.MANUAL

    def test_create_with_scheduler_source(self, store: JobStore) -> None:
        """Created job should respect source parameter when set to SCHEDULER."""
        result = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            source=JobSource.SCHEDULER,
        )
        assert result is not None
        job = result.job
        assert job.source == JobSource.SCHEDULER

    def test_source_is_retrievable_after_get(self, store: JobStore) -> None:
        """Source should be correctly stored and retrievable via get()."""
        result = store.create(
            "https://music.youtube.com/playlist?list=PLtest",
            source=JobSource.SCHEDULER,
        )
        assert result is not None
        job = result.job

        retrieved = store.get(job.id)
        assert retrieved is not None
        assert retrieved.source == JobSource.SCHEDULER

    def test_create_first_job_should_start_immediately(self, store: JobStore) -> None:
        """First job created should be marked for immediate start."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        should_start = result.should_start
        assert should_start is True

    def test_create_second_job_should_not_start_immediately(
        self, store: JobStore
    ) -> None:
        """Second job should be queued, not started immediately."""
        store.create("https://music.youtube.com/playlist?list=PL1")
        result = store.create("https://music.youtube.com/playlist?list=PL2")

        assert result is not None
        should_start = result.should_start
        assert should_start is False

    def test_get_existing_job(self, store: JobStore) -> None:
        """Should return job when it exists."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        created_job = result.job

        retrieved_job = store.get(created_job.id)
        assert retrieved_job is not None
        assert retrieved_job.id == created_job.id
        assert retrieved_job.url == created_job.url

    def test_get_nonexistent_job_returns_none(self, store: JobStore) -> None:
        """Should return None for non-existent job ID."""
        result = store.get("nonexistent-job-id")
        assert result is None

    def test_get_all_returns_jobs_in_fifo_order(self, store: JobStore) -> None:
        """Jobs should be returned in order of creation (oldest first)."""
        store.create("https://music.youtube.com/playlist?list=PL1")
        store.create("https://music.youtube.com/playlist?list=PL2")
        store.create("https://music.youtube.com/playlist?list=PL3")

        jobs = store.get_all()

        assert len(jobs) == 3
        assert jobs[0].id == "job-0001"
        assert jobs[1].id == "job-0002"
        assert jobs[2].id == "job-0003"

    def test_get_all_empty_store(self, store: JobStore) -> None:
        """Should return empty list when no jobs exist."""
        jobs = store.get_all()
        assert jobs == []

    def test_delete_finished_job(self, store: JobStore) -> None:
        """Should successfully delete a completed job."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, JobStatus.COMPLETED)
        assert store.release_active(job.id) is True

        deleted = store.delete(job.id)
        assert deleted is True
        assert store.get(job.id) is None

    def test_delete_nonexistent_job_returns_false(self, store: JobStore) -> None:
        """Should return False when deleting non-existent job."""
        deleted = store.delete("nonexistent-job-id")
        assert deleted is False

    def test_delete_running_job_returns_false(self, store: JobStore) -> None:
        """Should not delete jobs that are still running."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, JobStatus.DOWNLOADING)

        deleted = store.delete(job.id)
        assert deleted is False
        assert store.get(job.id) is not None

    def test_delete_pending_job_returns_false(self, store: JobStore) -> None:
        """Should not delete pending jobs."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        deleted = store.delete(job.id)
        assert deleted is False

    @pytest.mark.parametrize(
        "status",
        [JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED],
    )
    def test_delete_accepts_all_finished_statuses(
        self, store: JobStore, status: JobStatus
    ) -> None:
        """Should allow deletion of jobs with any finished status."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, status)
        assert store.release_active(job.id) is True

        deleted = store.delete(job.id)
        assert deleted is True

    def test_clear_finished_removes_all_finished_jobs(self, store: JobStore) -> None:
        """Should remove all completed, failed, and cancelled jobs."""
        # Create multiple jobs with different statuses
        store.create("https://music.youtube.com/playlist?list=PL1")  # will stay pending
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        r3 = store.create("https://music.youtube.com/playlist?list=PL3")
        r4 = store.create("https://music.youtube.com/playlist?list=PL4")

        assert r2 and r3 and r4
        store.transition(r2.job.id, JobStatus.COMPLETED)
        store.transition(r3.job.id, JobStatus.FAILED)
        store.transition(r4.job.id, JobStatus.CANCELLED)

        count = store.clear_finished()

        assert count == 3
        jobs = store.get_all()
        assert len(jobs) == 1
        assert jobs[0].id == "job-0001"

    def test_clear_finished_with_no_finished_jobs(self, store: JobStore) -> None:
        """Should return 0 when no finished jobs exist."""
        store.create("https://music.youtube.com/playlist?list=PL1")
        store.create("https://music.youtube.com/playlist?list=PL2")

        count = store.clear_finished()

        assert count == 0
        assert len(store.get_all()) == 2


# =============================================================================
# Test Class: Job State Transitions
# =============================================================================


class TestJobStateTransitions:
    """Tests for job state transitions via transition() and cancel()."""

    def test_transition_updates_status(self, store: JobStore) -> None:
        """Transition should update job status."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        updated = store.transition(job.id, JobStatus.FETCHING_INFO)

        assert updated is not None
        assert updated.status == JobStatus.FETCHING_INFO

    def test_transition_updates_progress(self, store: JobStore) -> None:
        """Transition should update progress when provided."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        updated = store.transition(job.id, JobStatus.DOWNLOADING, progress=0.5)

        assert updated is not None
        assert updated.progress == 0.5

    def test_transition_updates_content_info(
        self, store: JobStore, sample_content_info: ContentInfo
    ) -> None:
        """Transition should update content_info when provided."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        updated = store.transition(
            job.id,
            JobStatus.DOWNLOADING,
            content_info=sample_content_info,
        )

        assert updated is not None
        assert updated.content_info == sample_content_info

    def test_transition_updates_download_stats(
        self, store: JobStore, sample_download_stats: PhaseStats
    ) -> None:
        """Transition should update download_stats when provided."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        updated = store.transition(
            job.id,
            JobStatus.COMPLETED,
            download_stats=sample_download_stats,
        )

        assert updated is not None
        assert updated.download_stats == sample_download_stats

    def test_transition_updates_started_at(self, store: JobStore, clock: Any) -> None:
        """Transition should update started_at when provided."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        start_time = clock()
        updated = store.transition(
            job.id,
            JobStatus.FETCHING_INFO,
            started_at=start_time,
        )

        assert updated is not None
        assert updated.started_at == start_time

    def test_transition_to_finished_sets_completed_at(
        self, store: JobStore, clock: Any
    ) -> None:
        """Finishing a job should automatically set completed_at."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        updated = store.transition(job.id, JobStatus.COMPLETED)

        assert updated is not None
        assert updated.completed_at == clock()

    def test_transition_nonexistent_job_returns_none(self, store: JobStore) -> None:
        """Transition on non-existent job should return None."""
        result = store.transition("nonexistent-id", JobStatus.DOWNLOADING)
        assert result is None

    @pytest.mark.parametrize(
        "status",
        [JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED],
    )
    def test_transition_to_finished_needs_executor_release_before_next_job(
        self, store: JobStore, status: JobStatus
    ) -> None:
        """Transitioning to finished status should clear active job slot."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        should_start = result.should_start
        assert should_start is True

        # Create second job (queued)
        result2 = store.create("https://music.youtube.com/playlist?list=PL2")
        assert result2 is not None
        should_start2 = result2.should_start
        assert should_start2 is False

        # Finish first job
        store.transition(job.id, status)

        # Executor cleanup releases the serial worker slot before advancing.
        assert store.release_active(job.id) is True
        next_job = store.pop_next_pending()
        assert next_job is not None
        assert next_job.id == "job-0002"

    def test_cancel_pending_job(self, store: JobStore) -> None:
        """Should successfully cancel a pending job."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        cancelled = store.cancel(job.id)

        assert cancelled is True
        updated = store.get(job.id)
        assert updated is not None
        assert updated.status == JobStatus.CANCELLED

    def test_cancel_running_job(self, store: JobStore) -> None:
        """Should successfully cancel a running job."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, JobStatus.DOWNLOADING)
        cancelled = store.cancel(job.id)

        assert cancelled is True
        updated = store.get(job.id)
        assert updated is not None
        assert updated.status == JobStatus.CANCELLED

    def test_cancel_sets_completed_at(self, store: JobStore, clock: Any) -> None:
        """Cancelling a job should set completed_at."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.cancel(job.id)

        updated = store.get(job.id)
        assert updated is not None
        assert updated.completed_at == clock()

    def test_cancel_nonexistent_job_returns_false(self, store: JobStore) -> None:
        """Should return False when cancelling non-existent job."""
        cancelled = store.cancel("nonexistent-id")
        assert cancelled is False

    @pytest.mark.parametrize(
        "status",
        [JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED],
    )
    def test_cancel_finished_job_returns_false(
        self, store: JobStore, status: JobStatus
    ) -> None:
        """Should return False when cancelling already finished job."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, status)
        cancelled = store.cancel(job.id)

        assert cancelled is False

    @pytest.mark.parametrize(
        "status",
        [JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED],
    )
    def test_transition_on_finished_job_is_noop(
        self, store: JobStore, status: JobStatus
    ) -> None:
        """Transitioning a finished job should return it unchanged."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, status)

        # Attempt to overwrite finished status
        updated = store.transition(job.id, JobStatus.DOWNLOADING)

        assert updated is not None
        assert updated.status == status  # Still the original finished status


# =============================================================================
# Test Class: Queue Management
# =============================================================================


class TestQueueManagement:
    """Tests for queue operations: pop_next_pending, release_active."""

    def test_pop_next_pending_returns_first_pending(self, store: JobStore) -> None:
        """Should return the oldest pending job."""
        # Create first job (becomes active)
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        assert r1 is not None
        job1 = r1.job
        should_start = r1.should_start
        assert should_start is True

        # Create two more jobs while first is still active (they stay pending)
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        r3 = store.create("https://music.youtube.com/playlist?list=PL3")
        assert r2 is not None and r3 is not None
        assert r2.should_start is False  # Should not start immediately
        assert r3.should_start is False  # Should not start immediately

        # Complete and release first job after executor cleanup.
        store.transition(job1.id, JobStatus.COMPLETED)
        assert store.release_active(job1.id) is True

        # pop_next_pending should return the oldest pending job (job2)
        next_job = store.pop_next_pending()

        assert next_job is not None
        assert next_job.id == "job-0002"

    def test_pop_next_pending_empty_queue(self, store: JobStore) -> None:
        """Should return None when no pending jobs exist."""
        next_job = store.pop_next_pending()
        assert next_job is None

    def test_pop_next_pending_all_finished(self, store: JobStore) -> None:
        """Should return None when all jobs are finished."""
        r1 = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert r1 is not None
        store.transition(r1.job.id, JobStatus.COMPLETED)
        assert store.release_active(r1.job.id) is True

        next_job = store.pop_next_pending()
        assert next_job is None

    def test_pop_next_pending_does_not_claim_while_worker_is_active(
        self, store: JobStore
    ) -> None:
        """A pending job cannot run concurrently with the active worker."""
        # First job becomes active
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        assert r1 is not None
        should_start = r1.should_start
        assert should_start is True

        # Second job is pending
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        assert r2 is not None

        # A serial worker must finish and release before the queue advances.
        next_job = store.pop_next_pending()
        assert next_job is None

    def test_release_active_clears_slot(self, store: JobStore) -> None:
        """release_active should clear the active job slot."""
        r1 = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert r1 is not None
        job = r1.job

        released = store.release_active(job.id)

        assert released is True

    def test_release_active_wrong_job_returns_false(self, store: JobStore) -> None:
        """Should return False when releasing a job that isn't active."""
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        assert r1 and r2

        # job1 is active, try to release job2
        released = store.release_active(r2.job.id)

        assert released is False

    def test_release_active_allows_next_job_to_start(self, store: JobStore) -> None:
        """After release_active, next job should be able to start."""
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        assert r1 and r2
        job1 = r1.job

        # Cancel job1 (note: cancel does NOT release active slot)
        store.cancel(job1.id)

        # Release the active slot
        store.release_active(job1.id)

        # Now pop_next_pending should return job2
        next_job = store.pop_next_pending()
        assert next_job is not None
        assert next_job.id == "job-0002"

    def test_fifo_order_maintained(self, store: JobStore) -> None:
        """Jobs should be processed in FIFO order."""
        # Create first job (becomes active)
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        assert r1 is not None
        job1 = r1.job

        # Queue more jobs
        store.create("https://music.youtube.com/playlist?list=PL2")
        store.create("https://music.youtube.com/playlist?list=PL3")

        # Complete and release first job
        store.transition(job1.id, JobStatus.COMPLETED)
        store.release_active(job1.id)

        # Pop should return PL2 (second oldest)
        next_job = store.pop_next_pending()
        assert next_job is not None
        assert next_job.id == "job-0002"

        # Finish and release PL2 before claiming PL3.
        store.transition(next_job.id, JobStatus.COMPLETED)
        assert store.release_active(next_job.id) is True
        next_job2 = store.pop_next_pending()
        assert next_job2 is not None
        assert next_job2.id == "job-0003"


# =============================================================================
# Test Class: Capacity Limits and Pruning
# =============================================================================


class TestCapacityLimits:
    """Tests for MAX_JOBS capacity limits and pruning behavior."""

    def test_capacity_limit_reached(
        self, clock: Any, id_generator: Any, job_repository: JobRepository
    ) -> None:
        """Should return None when at capacity with no finished jobs to prune."""
        store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=JobEventBus(),
            repository=job_repository,
        )

        # Fill to capacity with pending jobs
        for i in range(JobStore.MAX_JOBS):
            result = store.create(f"https://music.youtube.com/playlist?list=PL{i}")
            assert result is not None

        # One more should fail
        result = store.create("https://music.youtube.com/playlist?list=PLextra")
        assert result is None

    def test_pruning_removes_oldest_finished(
        self, clock: Any, id_generator: Any, job_repository: JobRepository
    ) -> None:
        """When at capacity, oldest finished job should be pruned."""
        store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=JobEventBus(),
            repository=job_repository,
        )

        # Create jobs up to capacity
        for i in range(JobStore.MAX_JOBS):
            result = store.create(f"https://music.youtube.com/playlist?list=PL{i}")
            assert result is not None

        # Complete the first job
        store.transition("job-0001", JobStatus.COMPLETED)
        assert store.release_active("job-0001") is True

        # Now creating a new job should prune the completed one
        result = store.create("https://music.youtube.com/playlist?list=PLnew")
        assert result is not None

        # The completed job should be gone
        assert store.get("job-0001") is None
        # New job should exist
        assert store.get(result.job.id) is not None

    def test_pruning_multiple_finished_jobs(
        self, clock: Any, id_generator: Any, job_repository: JobRepository
    ) -> None:
        """Should prune enough finished jobs to make room."""
        store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=JobEventBus(),
            repository=job_repository,
        )

        # Fill to capacity
        for i in range(JobStore.MAX_JOBS):
            store.create(f"https://music.youtube.com/playlist?list=PL{i}")

        # Complete multiple jobs
        store.transition("job-0001", JobStatus.COMPLETED)
        store.transition("job-0002", JobStatus.FAILED)
        store.transition("job-0003", JobStatus.CANCELLED)
        assert store.release_active("job-0001") is True

        # Create new job - should prune job-0001 (oldest finished)
        result = store.create("https://music.youtube.com/playlist?list=PLnew")
        assert result is not None

        # Only job-0001 should be pruned (we only needed one slot)
        assert store.get("job-0001") is None
        assert store.get("job-0002") is not None  # Still exists
        assert store.get("job-0003") is not None  # Still exists

    def test_capacity_with_all_running_jobs(
        self, clock: Any, id_generator: Any, job_repository: JobRepository
    ) -> None:
        """Should fail when all jobs are running or pending."""
        store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=JobEventBus(),
            repository=job_repository,
        )

        # Fill with running jobs
        for i in range(JobStore.MAX_JOBS):
            result = store.create(f"https://music.youtube.com/playlist?list=PL{i}")
            assert result is not None
            store.transition(f"job-{i + 1:04d}", JobStatus.DOWNLOADING)

        # Cannot create new job
        result = store.create("https://music.youtube.com/playlist?list=PLextra")
        assert result is None


# =============================================================================
# Test Class: Thread Safety
# =============================================================================


class TestThreadSafety:
    """Tests for concurrent access to JobStore."""

    def test_concurrent_creates(
        self, clock: Any, id_generator: Any, job_repository: JobRepository
    ) -> None:
        """Multiple threads creating jobs should not cause race conditions."""
        store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=JobEventBus(),
            repository=job_repository,
        )
        results: list[tuple[str, bool] | None] = []
        lock = threading.Lock()

        def create_job(i: int) -> None:
            result = store.create(f"https://music.youtube.com/playlist?list=PL{i}")
            with lock:
                if result:
                    results.append((result.job.id, result.should_start))
                else:
                    results.append(None)

        threads = [threading.Thread(target=create_job, args=(i,)) for i in range(10)]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # All jobs should have been created
        valid_results = [r for r in results if r is not None]
        assert len(valid_results) == 10

        # Exactly one should have should_start=True
        start_count = sum(1 for _, should_start in valid_results if should_start)
        assert start_count == 1

        # All IDs should be unique
        ids = [r[0] for r in valid_results]
        assert len(set(ids)) == 10

    def test_concurrent_transitions(self, store: JobStore) -> None:
        """Concurrent transitions should not corrupt job state."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        progress_values: list[float] = []
        lock = threading.Lock()

        def update_progress(progress: float) -> None:
            store.transition(job.id, JobStatus.DOWNLOADING, progress=progress)
            updated = store.get(job.id)
            with lock:
                if updated:
                    progress_values.append(updated.progress)

        threads = [
            threading.Thread(target=update_progress, args=(i / 10,)) for i in range(10)
        ]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # All progress updates should have happened
        assert len(progress_values) == 10

        # Final progress should be one of the valid values
        final = store.get(job.id)
        assert final is not None
        assert 0.0 <= final.progress <= 0.9

    def test_concurrent_cancel_and_transition(self, store: JobStore) -> None:
        """Concurrent cancel and transition should not cause issues."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        results: dict[str, bool | None] = {}
        lock = threading.Lock()

        def cancel_job() -> None:
            cancelled = store.cancel(job.id)
            with lock:
                results["cancel"] = cancelled

        def transition_job() -> None:
            updated = store.transition(job.id, JobStatus.DOWNLOADING)
            with lock:
                results["transition"] = updated is not None

        t1 = threading.Thread(target=cancel_job)
        t2 = threading.Thread(target=transition_job)

        t1.start()
        t2.start()
        t1.join()
        t2.join()

        # Job should end up in a valid state
        final = store.get(job.id)
        assert final is not None
        assert final.status in (JobStatus.CANCELLED, JobStatus.DOWNLOADING)

    def test_concurrent_pop_next_pending(self, store: JobStore) -> None:
        """Only one thread should successfully pop a pending job."""
        # Create first job (becomes active)
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        assert r1 is not None

        # Create second job while first is active (so it stays PENDING)
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        assert r2 is not None
        assert r2.should_start is False  # Should NOT start immediately

        # Executor cleanup releases the serial worker slot.
        store.transition(r1.job.id, JobStatus.COMPLETED)
        assert store.release_active(r1.job.id) is True

        results: list[str | None] = []
        lock = threading.Lock()

        def pop_job() -> None:
            job = store.pop_next_pending()
            with lock:
                results.append(job.id if job else None)

        threads = [threading.Thread(target=pop_job) for _ in range(5)]

        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # Exactly one thread should have gotten the job
        non_none = [r for r in results if r is not None]
        assert len(non_none) == 1
        assert non_none[0] == "job-0002"


# =============================================================================
# Test Class: Edge Cases
# =============================================================================


class TestEdgeCases:
    """Tests for edge cases and boundary conditions."""

    def test_job_with_empty_url(self, store: JobStore) -> None:
        """Should allow jobs with empty URL (validation is caller's responsibility)."""
        result = store.create("")
        assert result is not None
        job = result.job
        assert job.url == ""

    def test_multiple_transitions_same_job(self, store: JobStore) -> None:
        """Multiple status transitions should be applied correctly."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        store.transition(job.id, JobStatus.FETCHING_INFO)
        store.transition(job.id, JobStatus.DOWNLOADING, progress=0.2)
        store.transition(job.id, JobStatus.DOWNLOADING, progress=0.5)
        store.transition(job.id, JobStatus.IMPORTING, progress=0.9)
        store.transition(job.id, JobStatus.COMPLETED, progress=1.0)

        final = store.get(job.id)
        assert final is not None
        assert final.status == JobStatus.COMPLETED
        assert final.progress == 1.0

    def test_transition_preserves_unset_fields(
        self, store: JobStore, sample_content_info: ContentInfo
    ) -> None:
        """Transition should not clear fields that aren't explicitly updated."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        # First transition sets content_info
        store.transition(
            job.id, JobStatus.DOWNLOADING, content_info=sample_content_info
        )

        # Second transition only updates progress
        store.transition(job.id, JobStatus.DOWNLOADING, progress=0.5)

        updated = store.get(job.id)
        assert updated is not None
        assert updated.content_info == sample_content_info
        assert updated.progress == 0.5

    def test_release_active_when_no_active_job(self, store: JobStore) -> None:
        """release_active should handle case with no active job."""
        # No jobs created yet
        released = store.release_active("nonexistent-id")
        assert released is False

    def test_cancel_does_not_release_active_slot(self, store: JobStore) -> None:
        """Cancelling a job should NOT automatically release the active slot."""
        r1 = store.create("https://music.youtube.com/playlist?list=PL1")
        r2 = store.create("https://music.youtube.com/playlist?list=PL2")
        assert r1 and r2

        job1 = r1.job
        should_start = r1.should_start
        assert should_start is True

        # Cancel job1
        store.cancel(job1.id)

        # pop_next_pending should NOT return job2 yet (active slot still held)
        # because cancel doesn't release the active slot
        # The executor must call release_active after cleanup

        # Verify the active slot is still held by checking release_active succeeds
        released = store.release_active(job1.id)
        assert released is True

        # Now pop should work
        next_job = store.pop_next_pending()
        assert next_job is not None
        assert next_job.id == "job-0002"

    def test_get_returns_same_object_reference(self, store: JobStore) -> None:
        """Consecutive gets should return the same job object."""
        result = store.create("https://music.youtube.com/playlist?list=PLtest")
        assert result is not None
        job = result.job

        job1 = store.get(job.id)
        job2 = store.get(job.id)

        assert job1 is job2

    def test_create_at_capacity_prunes_oldest_finished_first(
        self, clock: Any, id_generator: Any, job_repository: JobRepository
    ) -> None:
        """When pruning, oldest finished job should be removed first."""
        store = JobStore(
            clock=clock,
            id_generator=id_generator,
            event_bus=JobEventBus(),
            repository=job_repository,
        )

        # Fill to capacity
        for i in range(JobStore.MAX_JOBS):
            store.create(f"https://music.youtube.com/playlist?list=PL{i}")

        # Complete jobs in reverse order (newest first)
        store.transition("job-0003", JobStatus.COMPLETED)
        store.transition("job-0002", JobStatus.COMPLETED)
        store.transition("job-0001", JobStatus.COMPLETED)
        assert store.release_active("job-0001") is True

        # Create new job - should prune job-0001 (first in insertion order)
        store.create("https://music.youtube.com/playlist?list=PLnew")

        # job-0001 should be removed (oldest in OrderedDict)
        assert store.get("job-0001") is None
        # job-0002 and job-0003 should still exist
        assert store.get("job-0002") is not None
        assert store.get("job-0003") is not None
