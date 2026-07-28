"""Tests for JobExecutor lifecycle, timeout enforcement, and recovery."""

import asyncio
import threading
import time
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from yubal import (
    AudioCodec,
    CancelToken,
    DownloadResult,
    DownloadStatus,
    TrackMetadata,
)
from yubal_api.db.job_repository import JobRepository
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.track import TrackRecord
from yubal_api.domain.enums import JobMode, JobSource, JobStatus
from yubal_api.domain.job import ContentInfo, Job
from yubal_api.services.job_event_bus import JobEventBus
from yubal_api.services.job_executor import JobExecutor
from yubal_api.services.job_store import JobStore
from yubal_api.services.protocols import JobCreateResult
from yubal_api.services.sync_service import SyncResult, SyncService
from yubal_api.services.track_download_service import (
    AudioProperties,
    TrackDownloadService,
)


class FakeJobStore:
    """Minimal fake implementing the JobExecutionStore protocol."""

    def __init__(self) -> None:
        self.transitions: list[tuple[str, JobStatus]] = []
        self.transition_kwargs: list[dict[str, Any]] = []
        self.released: list[str] = []
        self._pending: list[Job] = []
        self.jobs: dict[str, Job] = {}

    def create(
        self,
        url: str,
        audio_format: AudioCodec = AudioCodec.OPUS,
        max_items: int | None = None,
        source: JobSource = JobSource.MANUAL,
        subscription_id: UUID | None = None,
        no_cache: bool = False,
        mode: JobMode = JobMode.DOWNLOAD,
        track_video_id: str | None = None,
        replace_existing: bool = False,
    ) -> JobCreateResult | None:
        job = Job(
            id="test-job",
            url=url,
            audio_format=audio_format,
            max_items=max_items,
            source=source,
            subscription_id=subscription_id,
            no_cache=no_cache,
            mode=mode,
            track_video_id=track_video_id,
            replace_existing=replace_existing,
        )
        self.jobs[job.id] = job
        return JobCreateResult(job, should_start=True)

    def transition(self, job_id: str, status: JobStatus, **kwargs: Any) -> Job:
        self.transitions.append((job_id, status))
        self.transition_kwargs.append(kwargs)
        current = self.get(job_id)
        assert current is not None
        if not current.status.is_finished:
            current.status = status
        return current

    def get(self, job_id: str) -> Job | None:
        return self.jobs.setdefault(
            job_id,
            Job(id=job_id, url="", audio_format=AudioCodec.OPUS),
        )

    def cancel(self, job_id: str) -> bool:
        current = self.get(job_id)
        if current is None or current.status.is_finished:
            return False
        current.status = JobStatus.CANCELLED
        return True

    def pop_next_pending(self) -> Job | None:
        return self._pending.pop(0) if self._pending else None

    def release_active(self, job_id: str) -> bool:
        self.released.append(job_id)
        return True


class RecordingStartExecutor(JobExecutor):
    """Exercise recovery claims without starting external sync work."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.started_job_ids: list[str] = []
        self.started_jobs: list[Job] = []

    def start_job(self, job: Job) -> None:
        self.started_job_ids.append(job.id)
        self.started_jobs.append(job)


def make_durable_store(
    clock: Any, id_generator: Any, job_repository: JobRepository
) -> JobStore:
    """Create a real persisted store for executor lifecycle tests."""
    return JobStore(
        clock=clock,
        id_generator=id_generator,
        event_bus=JobEventBus(),
        repository=job_repository,
    )


class TestExecutorRecovery:
    """A restart claims only one recoverable job and skips terminal work."""

    def test_track_transaction_recovery_receives_job_status_and_video_identity(
        self,
        tmp_path: Any,
    ) -> None:
        """Crash manifests are bound to both the durable job and exact track."""
        track_service = MagicMock()
        executor = JobExecutor(
            job_store=FakeJobStore(),
            base_path=tmp_path,
            track_download_service=track_service,
        )
        jobs = [
            Job(
                id="track-pending",
                url="",
                status=JobStatus.PENDING,
                track_video_id="video-pending",
            ),
            Job(
                id="track-done",
                url="",
                status=JobStatus.COMPLETED,
                track_video_id="video-done",
            ),
            Job(id="playlist", url="", status=JobStatus.FAILED),
        ]

        executor.recover_track_transactions(jobs)

        track_service.recover_transactions.assert_called_once_with(
            {
                "track-pending": (JobStatus.PENDING, "video-pending", False),
                "track-done": (JobStatus.COMPLETED, "video-done", False),
            }
        )

    def test_startup_replays_latest_track_intents_in_fifo_order(
        self,
        tmp_path: Any,
    ) -> None:
        """An older terminal row cannot erase a newer pending catalog intent."""
        events: list[tuple[str, str, bool | None]] = []

        class RecoveryCatalog:
            def restore_intent(
                self,
                video_id: str,
                *,
                replace_existing: bool,
            ) -> None:
                events.append(("restore", video_id, replace_existing))

            def reconcile(self, video_id: str) -> None:
                events.append(("reconcile", video_id, None))

        catalog: Any = RecoveryCatalog()
        executor = JobExecutor(
            job_store=FakeJobStore(),
            base_path=tmp_path,
            catalog_service=catalog,
        )
        jobs = [
            Job(
                id="older-terminal",
                url="",
                status=JobStatus.COMPLETED,
                track_video_id="still-queued",
            ),
            Job(
                id="latest-terminal",
                url="",
                status=JobStatus.CANCELLED,
                track_video_id="repair-me",
            ),
            Job(
                id="newer-pending",
                url="",
                status=JobStatus.PENDING,
                track_video_id="still-queued",
                replace_existing=True,
            ),
            Job(id="playlist", url="", status=JobStatus.COMPLETED),
        ]

        executor.reconcile_terminal_track_intents(jobs)

        assert events == [
            ("reconcile", "repair-me", None),
            ("restore", "still-queued", True),
        ]

    def test_completed_transaction_recovery_preserves_newer_pending_intent(
        self,
        tmp_path: Path,
    ) -> None:
        """Filesystem settlement precedes one replay of the latest crashed intent."""
        library = tmp_path / "library"
        catalog = FilesystemTrackCatalog()
        track_service, target = filesystem_track_service(library, catalog)
        track_service.redownload(
            "video_1",
            CancelToken(),
            job_id="older-completed",
        )
        jobs = [
            Job(
                id="older-completed",
                url="",
                status=JobStatus.COMPLETED,
                track_video_id="video_1",
                replace_existing=True,
            ),
            Job(
                id="newer-pending",
                url="",
                status=JobStatus.PENDING,
                track_video_id="video_1",
                replace_existing=True,
            ),
        ]
        executor = JobExecutor(
            job_store=FakeJobStore(),
            base_path=library,
            catalog_service=cast(Any, catalog),
            track_download_service=track_service,
        )

        executor.recover_track_transactions(jobs)
        executor.reconcile_terminal_track_intents(jobs)

        assert target.read_bytes() == b"replacement"
        assert not list(library.glob(".yubal-replace-*"))
        assert catalog.reconciled_video_ids == []
        assert catalog.restored_intents == [("video_1", True)]
        assert catalog.record.download_status == "replacing"

    def test_empty_track_history_still_scans_orphan_transactions(
        self,
        tmp_path: Any,
    ) -> None:
        """Pruned job rows do not strand private rollback material forever."""
        track_service = MagicMock()
        executor = JobExecutor(
            job_store=FakeJobStore(),
            base_path=tmp_path,
            track_download_service=track_service,
        )

        executor.recover_track_transactions([])

        track_service.recover_transactions.assert_called_once_with({})

    def test_resume_claims_only_the_oldest_pending_job(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
    ) -> None:
        """Recovery must not launch two concurrent workers from a durable FIFO."""
        job_store = make_durable_store(clock, id_generator, job_repository)
        first = job_store.create("https://music.youtube.com/playlist?list=first")
        second = job_store.create("https://music.youtube.com/playlist?list=second")
        assert first is not None and second is not None
        job_store.recover()
        executor = RecordingStartExecutor(job_store=job_store, base_path=tmp_path)

        resumed = executor.resume_pending_jobs()

        assert resumed is not None
        assert resumed.id == first.job.id
        assert executor.started_job_ids == [first.job.id]
        pending_job = job_store.get(second.job.id)
        assert pending_job is not None
        assert pending_job.status == JobStatus.PENDING
        assert job_store.pop_next_pending() is None

    def test_resume_skips_completed_failed_and_cancelled_jobs(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        make_job: Any,
        tmp_path: Any,
    ) -> None:
        """A restart must not revive any terminal status."""
        for status in (JobStatus.COMPLETED, JobStatus.FAILED, JobStatus.CANCELLED):
            job_repository.create(make_job(id=status.value, status=status))
        job_store = make_durable_store(clock, id_generator, job_repository)
        executor = RecordingStartExecutor(job_store=job_store, base_path=tmp_path)

        assert executor.resume_pending_jobs() is None
        assert executor.started_job_ids == []

    def test_resume_preserves_recovered_catalog_mode(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        make_job: Any,
        tmp_path: Any,
    ) -> None:
        """A restart dispatches persisted catalog intent, even from extraction."""
        job_repository.create(
            make_job(
                id="catalog-recovery",
                mode=JobMode.CATALOG,
                status=JobStatus.FETCHING_INFO,
            )
        )
        job_store = make_durable_store(clock, id_generator, job_repository)
        job_store.recover()
        executor = RecordingStartExecutor(job_store=job_store, base_path=tmp_path)

        resumed = executor.resume_pending_jobs()

        assert resumed is not None
        assert resumed.mode is JobMode.CATALOG

    def test_recovery_dispatches_catalog_before_follow_up_download(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        make_job: Any,
        tmp_path: Any,
    ) -> None:
        """Executor recovery preserves both modes and their durable serial order."""
        subscription_id = UUID(int=503)
        catalog = job_repository.create(
            make_job(
                id="catalog",
                subscription_id=subscription_id,
                mode=JobMode.CATALOG,
                status=JobStatus.FETCHING_INFO,
            )
        )
        download = job_repository.create(
            make_job(
                id="download",
                subscription_id=subscription_id,
                mode=JobMode.DOWNLOAD,
            )
        )
        store = make_durable_store(clock, id_generator, job_repository)
        store.recover()
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)

        assert executor.resume_pending_jobs() is not None
        assert [(job.id, job.mode) for job in executor.started_jobs] == [
            (catalog.id, JobMode.CATALOG)
        ]
        store.transition(catalog.id, JobStatus.COMPLETED)
        assert store.release_active(catalog.id) is True
        assert executor.resume_pending_jobs() is not None
        assert [(job.id, job.mode) for job in executor.started_jobs] == [
            (catalog.id, JobMode.CATALOG),
            (download.id, JobMode.DOWNLOAD),
        ]


class TestCatalogJobCreation:
    """Subscription catalog intents retain durable source metadata."""

    def test_catalog_job_uses_generated_cap_and_manual_source(
        self, tmp_path: Any
    ) -> None:
        store = FakeJobStore()
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)
        generated = Subscription(
            id=UUID(int=500),
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=generated",
            name="Generated",
            max_items=500,
        )

        created = executor.create_catalog_job(generated)

        assert created is not None
        assert created.job.mode is JobMode.CATALOG
        assert created.job.max_items == 500
        assert created.job.source is JobSource.MANUAL
        assert created.job.subscription_id == generated.id

    def test_catalog_request_reuses_existing_download(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
    ) -> None:
        """Executor catalog creation cannot weaken an existing download intent."""
        store = make_durable_store(clock, id_generator, job_repository)
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)
        subscription = Subscription(
            id=UUID(int=501),
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=501",
            name="Existing download",
        )
        download = executor.create_and_start_job(
            subscription.url,
            subscription_id=subscription.id,
            mode=JobMode.DOWNLOAD,
        )

        catalog = executor.create_catalog_job(subscription)

        assert download is not None and catalog is not None
        assert catalog.deduplicated is True
        assert catalog.job.id == download.job.id
        assert catalog.job.mode is JobMode.DOWNLOAD
        assert executor.started_job_ids == [download.job.id]

    def test_active_catalog_retains_one_follow_up_download(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
    ) -> None:
        """Executor queues stronger download intent behind claimed catalog work."""
        store = make_durable_store(clock, id_generator, job_repository)
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)
        subscription = Subscription(
            id=UUID(int=502),
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=502",
            name="Active catalog",
        )
        catalog = executor.create_catalog_job(subscription)
        assert catalog is not None

        download = executor.create_and_start_job(
            subscription.url,
            subscription_id=subscription.id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )
        repeated = executor.create_and_start_job(
            subscription.url,
            subscription_id=subscription.id,
            no_cache=True,
            mode=JobMode.DOWNLOAD,
        )

        assert download is not None and repeated is not None
        assert download.job.id != catalog.job.id
        assert download.job.mode is JobMode.DOWNLOAD
        assert repeated.job.no_cache is True
        assert download.should_start is False
        assert repeated.job.id == download.job.id
        assert repeated.deduplicated is True
        assert executor.started_job_ids == [catalog.job.id]

    def test_active_download_queues_and_reuses_forced_refresh(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
    ) -> None:
        """Executor preserves refresh requested after worker arguments capture."""
        store = make_durable_store(clock, id_generator, job_repository)
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)
        subscription_id = UUID(int=504)
        url = "https://music.youtube.com/playlist?list=504"
        active = executor.create_and_start_job(
            url,
            subscription_id=subscription_id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )
        ordinary = executor.create_and_start_job(
            url,
            subscription_id=subscription_id,
            no_cache=False,
            mode=JobMode.DOWNLOAD,
        )
        forced = executor.create_and_start_job(
            url,
            subscription_id=subscription_id,
            no_cache=True,
            mode=JobMode.DOWNLOAD,
        )
        repeated = executor.create_and_start_job(
            url,
            subscription_id=subscription_id,
            no_cache=True,
            mode=JobMode.DOWNLOAD,
        )

        assert active is not None
        assert ordinary is not None and ordinary.job.id == active.job.id
        assert forced is not None and forced.job.id != active.job.id
        assert forced.job.no_cache is True
        assert forced.should_start is False
        assert repeated is not None and repeated.job.id == forced.job.id
        assert executor.started_job_ids == [active.job.id]


class RecordingTrackDownloadService:
    """Record direct-track execution without filesystem or network work."""

    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.calls: list[tuple[str, bool]] = []

    def download(
        self,
        video_id: str,
        cancel_token: Any,
        *,
        job_id: str | None = None,
    ) -> object:
        del cancel_token
        assert job_id is not None
        self.calls.append((video_id, False))
        if self.error is not None:
            raise self.error
        return object()

    def redownload(
        self,
        video_id: str,
        cancel_token: Any,
        *,
        job_id: str | None = None,
    ) -> object:
        del cancel_token
        assert job_id is not None
        self.calls.append((video_id, True))
        if self.error is not None:
            raise self.error
        return object()

    def recover_transactions(self, job_states: Any) -> None:
        del job_states


class TransactionalTrackResult:
    """Observe whether the executor commits or aborts an installed result."""

    def __init__(self) -> None:
        self.finalized = threading.Event()
        self.aborted = threading.Event()

    def finalize(self) -> None:
        self.finalized.set()

    def abort(self) -> None:
        self.aborted.set()


class TransactionalTrackService:
    """Return a controllable two-phase result from either direct-track operation."""

    def __init__(self, result: TransactionalTrackResult) -> None:
        self.result = result
        self.calls = 0

    def download(
        self,
        video_id: str,
        cancel_token: Any,
        *,
        job_id: str | None = None,
    ) -> object:
        del video_id, cancel_token
        assert job_id is not None
        self.calls += 1
        return self.result

    redownload = download

    def recover_transactions(self, job_states: Any) -> None:
        del job_states


class FilesystemTrackCatalog:
    """Real-file catalog boundary that can hold the final post-install probe."""

    def __init__(
        self,
        *,
        probe_started: threading.Event | None = None,
        release_probe: threading.Event | None = None,
        missing: bool = False,
    ) -> None:
        self.record = TrackRecord(
            video_id="video_1",
            title="Song",
            artist="Artist",
            album="Album",
            output_path=None if missing else "Artist/Album/Song.opus",
            download_status="missing" if missing else "downloaded",
            codec=None if missing else "opus",
        )
        self.probe_started = probe_started
        self.release_probe = release_probe
        self.reconciled_video_ids: list[str] = []
        self.restored_intents: list[tuple[str, bool]] = []

    def get(self, video_id: str) -> TrackRecord | None:
        return self.record if video_id == self.record.video_id else None

    def probe_existing(self, video_id: str, path: Path) -> TrackRecord:
        del video_id, path
        if self.probe_started is not None:
            self.probe_started.set()
        if self.release_probe is not None:
            assert self.release_probe.wait(timeout=2)
        self.record.download_status = "downloaded"
        return self.record

    def record_failure(self, video_id: str, error: str) -> TrackRecord:
        del video_id
        self.record.last_error = error
        return self.record

    def reconcile(self, video_id: str) -> TrackRecord:
        self.reconciled_video_ids.append(video_id)
        self.record.download_status = "downloaded"
        self.record.last_error = None
        return self.record

    def restore_intent(
        self,
        video_id: str,
        *,
        replace_existing: bool,
    ) -> TrackRecord:
        self.restored_intents.append((video_id, replace_existing))
        self.record.download_status = "replacing" if replace_existing else "queued"
        return self.record


class FilesystemTrackPipeline:
    """Emit one actual staged file for executor/transaction integration tests."""

    def run(
        self,
        url: str,
        base_path: Path,
        cancel_token: CancelToken,
        *,
        strict_postprocessing: bool,
    ) -> DownloadResult:
        del url, cancel_token
        assert strict_postprocessing is True
        output = base_path / "Artist" / "Album" / "Song.opus"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(b"replacement")
        output.with_suffix(".lrc").write_bytes(b"new lyrics")
        return DownloadResult(
            track=TrackMetadata(
                source_video_id="video_1",
                atv_video_id="video_1",
                title="Song",
                artists=["Artist"],
                album="Album",
                album_artists=["Artist"],
            ),
            status=DownloadStatus.SUCCESS,
            output_path=output,
            video_id_used="video_1",
        )


def filesystem_track_service(
    library: Path,
    catalog: FilesystemTrackCatalog,
) -> tuple[TrackDownloadService, Path]:
    """Create a real replacement service and its original target."""
    target = library / "Artist" / "Album" / "Song.opus"
    if catalog.record.output_path is not None:
        target.parent.mkdir(parents=True)
        target.write_bytes(b"original")
        target.with_suffix(".lrc").write_bytes(b"old lyrics")
    return (
        TrackDownloadService(
            catalog=catalog,
            base_path=library,
            audio_format=AudioCodec.OPUS,
            pipeline=FilesystemTrackPipeline(),
            audio_prober=lambda _path: AudioProperties(
                "opus",
                256.0,
                48_000,
                2,
            ),
        ),
        target,
    )


@pytest.mark.enable_socket
class TestTrackJobExecution:
    """Individual track intent uses its own direct pipeline and durable lifecycle."""

    def test_create_track_job_persists_exact_target_url_and_intent(
        self, tmp_path: Any
    ) -> None:
        """Executor enqueue never accepts a browser path or loses replacement intent."""
        store = FakeJobStore()
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)

        created = executor.create_track_job(
            subscription_id=UUID(int=601),
            video_id="video_1",
            replace_existing=True,
        )

        assert created is not None
        assert created.job.url == "https://music.youtube.com/watch?v=video_1"
        assert created.job.subscription_id == UUID(int=601)
        assert created.job.track_video_id == "video_1"
        assert created.job.replace_existing is True
        assert created.job.mode is JobMode.DOWNLOAD

    @pytest.mark.asyncio
    @pytest.mark.parametrize("replace_existing", [False, True])
    async def test_direct_track_dispatch_bypasses_subscription_sync_and_callbacks(
        self,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
        replace_existing: bool,
    ) -> None:
        """Track execution branches before SyncService and playlist metadata updates."""
        store = FakeJobStore()
        track_service = RecordingTrackDownloadService()
        subscription_service = MagicMock()

        class UnexpectedSyncService:
            def __init__(self, *_args: Any, **_kwargs: Any) -> None:
                raise AssertionError("track job constructed SyncService")

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService", UnexpectedSyncService
        )
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            subscription_service=subscription_service,
            catalog_service=MagicMock(),
            track_download_service=track_service,
        )

        await executor._run_job(
            "track-job",
            "https://music.youtube.com/watch?v=video_1",
            subscription_id=UUID(int=602),
            track_video_id="video_1",
            replace_existing=replace_existing,
        )

        assert track_service.calls == [("video_1", replace_existing)]
        assert [status for _, status in store.transitions] == [
            JobStatus.FETCHING_INFO,
            JobStatus.DOWNLOADING,
            JobStatus.COMPLETED,
        ]
        subscription_service.update.assert_not_called()

    @pytest.mark.asyncio
    async def test_direct_track_failure_marks_job_failed_and_continues_queue(
        self, tmp_path: Any
    ) -> None:
        """A failed song cannot strand the serial worker slot or next durable row."""
        store = FakeJobStore()
        next_job = Job(
            id="next",
            url="https://music.youtube.com/playlist?list=next",
        )
        store._pending.append(next_job)
        track_service = RecordingTrackDownloadService(
            error=RuntimeError("track failed")
        )
        executor = RecordingStartExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=track_service,
        )

        await executor._run_job(
            "track-job",
            "https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
        )

        assert [status for _, status in store.transitions][-1] is JobStatus.FAILED
        assert store.released == ["track-job"]
        assert executor.started_job_ids == ["next"]

    @pytest.mark.asyncio
    async def test_track_install_aborts_when_cancel_wins_completed_transition(
        self,
        tmp_path: Any,
    ) -> None:
        """A terminal CANCELLED row wins over a returned filesystem install."""

        class CancellationWinsStore(FakeJobStore):
            def transition(
                self,
                job_id: str,
                status: JobStatus,
                **kwargs: Any,
            ) -> Job:
                if status is JobStatus.COMPLETED:
                    assert self.cancel(job_id) is True
                return super().transition(job_id, status, **kwargs)

        store = CancellationWinsStore()
        result = TransactionalTrackResult()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=TransactionalTrackService(result),
        )

        await executor._run_job(
            "cancel-wins",
            "https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
        )

        assert result.aborted.is_set() is True
        assert result.finalized.is_set() is False
        stored = store.get("cancel-wins")
        assert stored is not None
        assert stored.status is JobStatus.CANCELLED
        assert store.released == ["cancel-wins"]

    @pytest.mark.asyncio
    async def test_track_install_aborts_when_completed_persistence_fails(
        self,
        tmp_path: Any,
    ) -> None:
        """A failed durable COMPLETED write cannot consume rollback material."""

        class CompletedWriteFailsStore(FakeJobStore):
            def transition(
                self,
                job_id: str,
                status: JobStatus,
                **kwargs: Any,
            ) -> Job:
                if status is JobStatus.COMPLETED:
                    raise OSError("completed persistence failed")
                return super().transition(job_id, status, **kwargs)

        store = CompletedWriteFailsStore()
        result = TransactionalTrackResult()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=TransactionalTrackService(result),
        )

        await executor._run_job(
            "complete-fails",
            "https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
        )

        assert result.aborted.is_set() is True
        assert result.finalized.is_set() is False
        stored = store.get("complete-fails")
        assert stored is not None
        assert stored.status is JobStatus.FAILED
        assert store.released == ["complete-fails"]

    @pytest.mark.asyncio
    async def test_failed_completed_write_restores_real_installed_file(
        self,
        tmp_path: Path,
    ) -> None:
        """The durable commit boundary keeps a filesystem-real backup alive."""

        class CompletedWriteFailsStore(FakeJobStore):
            def transition(
                self,
                job_id: str,
                status: JobStatus,
                **kwargs: Any,
            ) -> Job:
                if status is JobStatus.COMPLETED:
                    raise OSError("completed persistence failed")
                return super().transition(job_id, status, **kwargs)

        store = CompletedWriteFailsStore()
        library = tmp_path / "library"
        service, target = filesystem_track_service(
            library,
            FilesystemTrackCatalog(),
        )
        executor = JobExecutor(
            job_store=store,
            base_path=library,
            track_download_service=service,
        )

        await executor._run_job(
            "real-complete-fails",
            "https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
            replace_existing=True,
        )

        assert target.read_bytes() == b"original"
        assert target.with_suffix(".lrc").read_bytes() == b"old lyrics"
        assert not list(target.parent.glob(".yubal-replace-*"))
        stored = store.get("real-complete-fails")
        assert stored is not None
        assert stored.status is JobStatus.FAILED

    @pytest.mark.asyncio
    async def test_failed_completed_write_removes_real_first_install(
        self,
        tmp_path: Path,
    ) -> None:
        """A missing-track install is not committed before the durable job row."""

        class CompletedWriteFailsStore(FakeJobStore):
            def transition(
                self,
                job_id: str,
                status: JobStatus,
                **kwargs: Any,
            ) -> Job:
                if status is JobStatus.COMPLETED:
                    raise OSError("completed persistence failed")
                return super().transition(job_id, status, **kwargs)

        store = CompletedWriteFailsStore()
        library = tmp_path / "library"
        service, target = filesystem_track_service(
            library,
            FilesystemTrackCatalog(missing=True),
        )
        executor = JobExecutor(
            job_store=store,
            base_path=library,
            track_download_service=service,
        )

        await executor._run_job(
            "real-new-complete-fails",
            "https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
        )

        assert not target.exists()
        assert not target.with_suffix(".lrc").exists()
        assert not list(target.parent.glob(".yubal-replace-*"))
        stored = store.get("real-new-complete-fails")
        assert stored is not None
        assert stored.status is JobStatus.FAILED

    @pytest.mark.asyncio
    async def test_timeout_during_final_probe_restores_real_installed_file(
        self,
        tmp_path: Path,
    ) -> None:
        """A timed-out post-install probe drains rollback before FIFO release."""
        store = FakeJobStore()
        probe_started = threading.Event()
        release_probe = threading.Event()
        library = tmp_path / "library"
        service, target = filesystem_track_service(
            library,
            FilesystemTrackCatalog(
                probe_started=probe_started,
                release_probe=release_probe,
            ),
        )
        executor = JobExecutor(
            job_store=store,
            base_path=library,
            track_download_service=service,
            job_timeout=0.02,
        )
        task = asyncio.create_task(
            executor._run_job(
                "real-timeout",
                "https://music.youtube.com/watch?v=video_1",
                track_video_id="video_1",
                replace_existing=True,
            )
        )
        try:
            assert await asyncio.to_thread(probe_started.wait, 1)
            await asyncio.sleep(0.05)
        finally:
            release_probe.set()
        await asyncio.wait_for(task, timeout=1)

        assert target.read_bytes() == b"original"
        assert target.with_suffix(".lrc").read_bytes() == b"old lyrics"
        assert not list(target.parent.glob(".yubal-replace-*"))
        stored = store.get("real-timeout")
        assert stored is not None
        assert stored.status is JobStatus.FAILED
        assert store.released == ["real-timeout"]

    @pytest.mark.asyncio
    async def test_start_job_registers_token_before_scheduling_execution(
        self,
        tmp_path: Any,
    ) -> None:
        """Immediate cancellation cannot fall between create_task and token setup."""
        store = FakeJobStore()
        job = Job(
            id="cancel-before-loop",
            url="https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
        )
        store.jobs[job.id] = job
        track_service = RecordingTrackDownloadService()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=track_service,
        )

        executor.start_job(job)
        assert executor.cancel_job(job.id) is True
        assert store.cancel(job.id) is True
        await asyncio.gather(*executor._background_tasks, return_exceptions=True)

        assert track_service.calls == []
        stored = store.get(job.id)
        assert stored is not None
        assert stored.status is JobStatus.CANCELLED

    @pytest.mark.asyncio
    async def test_cancelled_durable_row_never_executes_external_work(
        self,
        tmp_path: Any,
    ) -> None:
        """A stale scheduled task must re-read the terminal durable state."""
        store = FakeJobStore()
        job = Job(
            id="already-cancelled",
            url="https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
            status=JobStatus.CANCELLED,
        )
        store.jobs[job.id] = job
        track_service = RecordingTrackDownloadService()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=track_service,
        )

        executor.start_job(job)
        await asyncio.gather(*executor._background_tasks, return_exceptions=True)

        assert track_service.calls == []
        stored = store.get(job.id)
        assert stored is not None
        assert stored.status is JobStatus.CANCELLED

    @pytest.mark.asyncio
    async def test_nonpending_durable_row_never_executes_external_work(
        self,
        tmp_path: Any,
    ) -> None:
        """A duplicate task cannot re-enter an already active durable job."""
        store = FakeJobStore()
        job = Job(
            id="already-active",
            url="https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
            status=JobStatus.FETCHING_INFO,
        )
        store.jobs[job.id] = job
        track_service = RecordingTrackDownloadService()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=track_service,
        )

        executor.start_job(job)
        await asyncio.gather(*executor._background_tasks, return_exceptions=True)

        assert track_service.calls == []
        assert store.get(job.id) is job
        assert job.status is JobStatus.FETCHING_INFO

    @pytest.mark.asyncio
    async def test_duplicate_start_keeps_original_cancellation_token(
        self,
        tmp_path: Any,
    ) -> None:
        """A stale duplicate dispatch cannot replace the running worker token."""
        store = FakeJobStore()
        job = Job(
            id="duplicate-start",
            url="https://music.youtube.com/watch?v=video_1",
            track_video_id="video_1",
        )
        store.jobs[job.id] = job
        track_service = RecordingTrackDownloadService()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=track_service,
        )

        executor.start_job(job)
        original_token = executor._cancel_tokens[job.id]
        executor.start_job(job)

        assert executor._cancel_tokens[job.id] is original_token
        assert len(executor._background_tasks) == 1
        await asyncio.gather(*executor._background_tasks, return_exceptions=True)
        assert track_service.calls == [("video_1", False)]

    def test_recovered_track_job_retains_dispatch_arguments(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        make_job: Any,
        tmp_path: Any,
    ) -> None:
        """Restart recovery hands the executor the same canonical replacement target."""
        job_repository.create(
            make_job(
                id="recover-track",
                url="https://music.youtube.com/watch?v=video_1",
                track_video_id="video_1",
                replace_existing=True,
                status=JobStatus.DOWNLOADING,
            )
        )
        store = make_durable_store(clock, id_generator, job_repository)
        store.recover()
        executor = RecordingStartExecutor(job_store=store, base_path=tmp_path)

        resumed = executor.resume_pending_jobs()

        assert resumed is not None
        assert resumed.track_video_id == "video_1"
        assert resumed.replace_existing is True


@pytest.mark.enable_socket
class TestExecutorGracefulShutdown:
    """Graceful process shutdown preserves recoverable work and FIFO order."""

    @pytest.mark.asyncio
    async def test_shutdown_preserves_interrupted_job_and_does_not_handoff(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Shutdown cancellation leaves active work recoverable and queued work idle."""
        job_store = make_durable_store(clock, id_generator, job_repository)
        active = job_store.create("https://music.youtube.com/playlist?list=active")
        pending = job_store.create("https://music.youtube.com/playlist?list=pending")
        assert active is not None and pending is not None
        sync_started = asyncio.Event()
        permit_completion = asyncio.Event()
        run_count = 0

        async def controlled_to_thread(
            _function: Any, *args: Any, **kwargs: Any
        ) -> SyncResult:
            """Keep the real executor lifecycle while replacing external work."""
            del args, kwargs
            nonlocal run_count
            run_count += 1
            if run_count == 1:
                sync_started.set()
                await permit_completion.wait()
                raise RuntimeError("worker interrupted during shutdown")
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.asyncio.to_thread", controlled_to_thread
        )
        executor = JobExecutor(job_store=job_store, base_path=tmp_path)

        executor.start_job(active.job)
        await asyncio.wait_for(sync_started.wait(), timeout=1.0)
        try:
            executor.begin_shutdown()
            permit_completion.set()

            resumed_pending: Job | None = None
            for _ in range(100):
                resumed_pending = job_store.pop_next_pending()
                if resumed_pending is not None:
                    break
                await asyncio.sleep(0.01)
        finally:
            permit_completion.set()
            executor.cancel_all_jobs()
            await asyncio.gather(*executor._background_tasks, return_exceptions=True)

        assert resumed_pending is not None
        assert resumed_pending.id == pending.job.id
        persisted_active = job_repository.get(active.job.id)
        assert persisted_active is not None
        assert persisted_active.status == JobStatus.FETCHING_INFO

    @pytest.mark.asyncio
    async def test_shutdown_before_task_registration_skips_external_work(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A shutdown race cannot start work after its task has been scheduled."""
        job_store = make_durable_store(clock, id_generator, job_repository)
        active = job_store.create("https://music.youtube.com/playlist?list=active")
        pending = job_store.create("https://music.youtube.com/playlist?list=pending")
        assert active is not None and pending is not None
        external_work_calls = 0

        async def controlled_to_thread(
            _function: Any, *args: Any, **kwargs: Any
        ) -> SyncResult:
            del args, kwargs
            nonlocal external_work_calls
            external_work_calls += 1
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.asyncio.to_thread", controlled_to_thread
        )
        executor = JobExecutor(job_store=job_store, base_path=tmp_path)

        executor.start_job(active.job)
        executor.begin_shutdown()
        await asyncio.gather(*executor._background_tasks, return_exceptions=True)

        assert external_work_calls == 0
        resumed_active = job_store.pop_next_pending()
        assert resumed_active is not None
        assert resumed_active.id == active.job.id
        pending_job = job_store.get(pending.job.id)
        assert pending_job is not None
        assert pending_job.status == JobStatus.PENDING
        assert job_store.pop_next_pending() is None

    @pytest.mark.asyncio
    async def test_shutdown_timeout_preserves_recoverable_job_status(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A timeout after process shutdown must not turn work into FAILED."""
        job_store = make_durable_store(clock, id_generator, job_repository)
        active = job_store.create("https://music.youtube.com/playlist?list=active")
        pending = job_store.create("https://music.youtube.com/playlist?list=pending")
        assert active is not None and pending is not None
        sync_started = asyncio.Event()
        never_finishes = asyncio.Event()

        async def controlled_to_thread(
            _function: Any, *args: Any, **kwargs: Any
        ) -> SyncResult:
            del args, kwargs
            sync_started.set()
            await never_finishes.wait()
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.asyncio.to_thread", controlled_to_thread
        )
        executor = JobExecutor(
            job_store=job_store,
            base_path=tmp_path,
            job_timeout=0.01,
        )

        executor.start_job(active.job)
        await asyncio.wait_for(sync_started.wait(), timeout=1.0)
        executor.begin_shutdown()

        await asyncio.sleep(0.03)
        assert any(not task.done() for task in executor._background_tasks)
        never_finishes.set()
        await asyncio.gather(*executor._background_tasks, return_exceptions=True)
        persisted_active = job_repository.get(active.job.id)
        assert persisted_active is not None
        assert persisted_active.status == JobStatus.FETCHING_INFO
        job_store.recover()
        resumed_active = job_store.pop_next_pending()

        assert resumed_active is not None
        assert resumed_active.id == active.job.id
        pending_job = job_store.get(pending.job.id)
        assert pending_job is not None
        assert pending_job.status == JobStatus.PENDING

    @pytest.mark.asyncio
    async def test_bounded_drain_does_not_cancel_worker_when_wait_times_out(
        self,
        clock: Any,
        id_generator: Any,
        job_repository: JobRepository,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A bounded join may time out but must not abort the worker it awaits."""
        job_store = make_durable_store(clock, id_generator, job_repository)
        active = job_store.create("https://music.youtube.com/playlist?list=active")
        assert active is not None
        worker_started = asyncio.Event()
        allow_worker_finish = asyncio.Event()
        worker_cancelled = False

        async def controlled_to_thread(
            _function: Any, *args: Any, **kwargs: Any
        ) -> SyncResult:
            del args, kwargs
            nonlocal worker_cancelled
            worker_started.set()
            try:
                await allow_worker_finish.wait()
            except asyncio.CancelledError:
                worker_cancelled = True
                raise
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.asyncio.to_thread", controlled_to_thread
        )
        executor = JobExecutor(job_store=job_store, base_path=tmp_path)

        executor.start_job(active.job)
        await asyncio.wait_for(worker_started.wait(), timeout=1.0)
        executor.begin_shutdown()
        try:
            assert await executor.drain(timeout_seconds=0.01) is False
            assert worker_cancelled is False
        finally:
            allow_worker_finish.set()
            await asyncio.gather(*executor._background_tasks, return_exceptions=True)


@pytest.mark.enable_socket
class TestExecutorTimeout:
    """Tests for timeout enforcement in _run_job."""

    @pytest.fixture
    def store(self) -> FakeJobStore:
        return FakeJobStore()

    @pytest.fixture
    def executor(self, store: FakeJobStore, tmp_path: Any) -> JobExecutor:
        return JobExecutor(job_store=store, base_path=tmp_path, job_timeout=0.1)

    @pytest.mark.asyncio
    async def test_timeout_triggers_cancellation_and_fails_job(
        self,
        executor: JobExecutor,
        store: FakeJobStore,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Timeout should mark job FAILED and trigger cancel token."""

        def blocking_run(*_args: Any, **_kwargs: Any) -> SyncResult:
            time.sleep(0.5)
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            blocking_run,
        )

        await executor._run_job("test-job", "https://example.com")

        # Should have transitioned to FETCHING_INFO then FAILED
        statuses = [s for _, s in store.transitions]
        assert JobStatus.FETCHING_INFO in statuses
        assert statuses[-1] == JobStatus.FAILED

        # Cancel token cleaned up in finally
        assert "test-job" not in executor._cancel_tokens

        # Active slot should have been released
        assert "test-job" in store.released

    @pytest.mark.asyncio
    @pytest.mark.parametrize("direct_track", [False, True])
    async def test_timeout_drains_worker_before_releasing_serial_slot(
        self,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
        direct_track: bool,
    ) -> None:
        """A timed-out thread must exit before the durable FIFO advances."""
        store = FakeJobStore()
        store._pending.append(
            Job(
                id="next-job",
                url="https://music.youtube.com/playlist?list=next",
            )
        )
        started = threading.Event()
        cancellation_seen = threading.Event()
        allow_exit = threading.Event()
        exited = threading.Event()

        def block_until_released(cancel_token: Any) -> object:
            started.set()
            while not cancel_token.is_cancelled:
                time.sleep(0.001)
            cancellation_seen.set()
            allow_exit.wait(timeout=2)
            exited.set()
            return object()

        class BlockingTrackService:
            def download(
                self,
                video_id: str,
                cancel_token: Any,
                *,
                job_id: str | None = None,
            ) -> object:
                del video_id
                assert job_id is not None
                return block_until_released(cancel_token)

            redownload = download

            def recover_transactions(self, job_states: Any) -> None:
                del job_states

        def blocking_sync(
            _self: Any,
            _url: str,
            _on_progress: Any,
            cancel_token: Any,
            *_args: Any,
            **_kwargs: Any,
        ) -> SyncResult:
            block_until_released(cancel_token)
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            blocking_sync,
        )
        executor = RecordingStartExecutor(
            job_store=store,
            base_path=tmp_path,
            track_download_service=BlockingTrackService(),
            job_timeout=0.02,
        )
        task = asyncio.create_task(
            executor._run_job(
                "timed-out",
                "https://music.youtube.com/watch?v=video_1",
                track_video_id="video_1" if direct_track else None,
            )
        )

        try:
            for _ in range(200):
                if started.is_set():
                    break
                await asyncio.sleep(0.001)
            assert started.is_set()
            for _ in range(200):
                if cancellation_seen.is_set():
                    break
                await asyncio.sleep(0.001)
            assert cancellation_seen.is_set()
            assert exited.is_set() is False
            assert task.done() is False
            assert store.released == []
            assert executor.started_job_ids == []
        finally:
            allow_exit.set()
            await asyncio.wait_for(task, timeout=1)

        assert exited.is_set() is True
        assert store.released == ["timed-out"]
        assert executor.started_job_ids == ["next-job"]
        assert [status for _, status in store.transitions][-1] is JobStatus.FAILED

    @pytest.mark.asyncio
    async def test_repeated_task_cancellation_cannot_abandon_worker(
        self,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A second cancellation while joining must not release a live worker."""
        store = FakeJobStore()
        started = threading.Event()
        cancellation_seen = threading.Event()
        allow_exit = threading.Event()
        exited = threading.Event()

        def blocking_sync(
            _self: Any,
            _url: str,
            _on_progress: Any,
            cancel_token: Any,
            *_args: Any,
            **_kwargs: Any,
        ) -> SyncResult:
            started.set()
            while not cancel_token.is_cancelled:
                time.sleep(0.001)
            cancellation_seen.set()
            allow_exit.wait(timeout=2)
            exited.set()
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            blocking_sync,
        )
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            job_timeout=10,
        )
        task = asyncio.create_task(
            executor._run_job("cancelled-twice", "https://example.com")
        )

        try:
            for _ in range(200):
                if started.is_set():
                    break
                await asyncio.sleep(0.001)
            assert started.is_set()
            task.cancel()
            for _ in range(200):
                if cancellation_seen.is_set():
                    break
                await asyncio.sleep(0.001)
            assert cancellation_seen.is_set()
            task.cancel()
            await asyncio.sleep(0.02)
            assert task.done() is False
            assert store.released == []
        finally:
            allow_exit.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(asyncio.shield(task), timeout=1)

        assert exited.is_set() is True
        assert store.released == ["cancelled-twice"]

    @pytest.mark.asyncio
    async def test_normal_completion_within_timeout(
        self,
        executor: JobExecutor,
        store: FakeJobStore,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Job finishing before timeout should complete normally."""

        def fast_run(*_args: Any, **_kwargs: Any) -> SyncResult:
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            fast_run,
        )

        await executor._run_job("test-job", "https://example.com")

        statuses = [s for _, s in store.transitions]
        assert JobStatus.COMPLETED in statuses
        assert JobStatus.FAILED not in statuses
        assert "test-job" in store.released


@pytest.mark.enable_socket
class TestExecutorAudioQuality:
    """Tests for audio_quality propagation through JobExecutor to SyncService."""

    @pytest.fixture
    def store(self) -> FakeJobStore:
        return FakeJobStore()

    @pytest.mark.asyncio
    async def test_audio_quality_passed_to_sync_service(
        self,
        store: FakeJobStore,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """audio_quality should be forwarded to SyncService."""
        executor = JobExecutor(job_store=store, base_path=tmp_path, audio_quality=5)

        captured_quality: list[int] = []

        original_init = SyncService.__init__

        def spy_init(self: Any, *args: Any, **kwargs: Any) -> None:
            original_init(self, *args, **kwargs)
            captured_quality.append(self.audio_quality)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.__init__",
            spy_init,
        )
        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            lambda *a, **kw: SyncResult(success=True),
        )

        await executor._run_job("test-job", "https://example.com")

        assert captured_quality == [5]

    @pytest.mark.asyncio
    async def test_audio_quality_defaults_to_zero(
        self,
        store: FakeJobStore,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """audio_quality should default to 0 (best) when not specified."""
        executor = JobExecutor(job_store=store, base_path=tmp_path)

        captured_quality: list[int] = []

        original_init = SyncService.__init__

        def spy_init(self: Any, *args: Any, **kwargs: Any) -> None:
            original_init(self, *args, **kwargs)
            captured_quality.append(self.audio_quality)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.__init__",
            spy_init,
        )
        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            lambda *a, **kw: SyncResult(success=True),
        )

        await executor._run_job("test-job", "https://example.com")

        assert captured_quality == [0]


@pytest.mark.enable_socket
class TestExecutorCacheControl:
    """Tests for cache-control propagation through JobExecutor."""

    @pytest.mark.asyncio
    async def test_no_cache_passed_to_sync_service(
        self,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A no-cache job should force SyncService to refresh metadata."""
        store = FakeJobStore()
        executor = JobExecutor(job_store=store, base_path=tmp_path)
        captured: list[bool] = []

        def capture_run(
            _self: Any,
            _url: str,
            _on_progress: Any,
            _cancel_token: Any,
            _max_items: int | None,
            no_cache: bool,
            *,
            callbacks: Any = None,
        ) -> SyncResult:
            captured.append(no_cache)
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            capture_run,
        )

        await executor._run_job("test-job", "https://example.com", no_cache=True)

        assert captured == [True]


@pytest.mark.enable_socket
class TestExecutorCatalogMode:
    """Catalog jobs complete after metadata extraction and catalog persistence."""

    @pytest.mark.asyncio
    async def test_catalog_job_only_transitions_fetching_to_completed(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        store = FakeJobStore()
        executor = JobExecutor(job_store=store, base_path=tmp_path)
        calls: list[dict[str, Any]] = []

        def capture_run(*_args: Any, **kwargs: Any) -> SyncResult:
            calls.append(kwargs)
            return SyncResult(
                success=True,
                content_info=ContentInfo(title="Catalog", artist="Artist"),
            )

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            capture_run,
        )

        await executor._run_job(
            "catalog-job",
            "https://music.youtube.com/playlist?list=catalog",
            subscription_id=UUID(int=77),
            mode=JobMode.CATALOG,
        )

        assert calls == [{"metadata_only": True}]
        assert [status for _, status in store.transitions] == [
            JobStatus.FETCHING_INFO,
            JobStatus.COMPLETED,
        ]
        assert store.transition_kwargs[-1]["download_stats"] is None


@pytest.mark.enable_socket
class TestExecutorCatalogCallbacks:
    """Catalog persistence is attached only to subscription-backed job runs."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("subscription_id", [UUID(int=7), None])
    async def test_catalog_callbacks_require_subscription_and_catalog_service(
        self,
        subscription_id: UUID | None,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Manual URL jobs never accidentally write a playlist catalog."""
        store = FakeJobStore()

        class CatalogDouble:
            def replace_membership(
                self, _subscription_id: UUID, _tracks: object
            ) -> None:
                return None

            def record_result(self, _result: object) -> None:
                return None

        catalog_service: Any = CatalogDouble()
        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            catalog_service=catalog_service,
        )
        observed_callbacks: list[Any] = []

        def capture_run(
            _self: Any,
            _url: str,
            _on_progress: Any,
            _cancel_token: Any,
            _max_items: int | None,
            _no_cache: bool,
            *,
            callbacks: Any = None,
        ) -> SyncResult:
            observed_callbacks.append(callbacks)
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            capture_run,
        )

        await executor._run_job(
            "test-job", "https://example.com", subscription_id=subscription_id
        )

        assert (observed_callbacks[0] is not None) is (subscription_id is not None)

    @pytest.mark.asyncio
    async def test_catalog_callbacks_call_membership_before_download_results(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Executor supplies subscription-bound catalog callbacks as one unit."""
        store = FakeJobStore()
        calls: list[tuple[str, object]] = []

        class CatalogDouble:
            def replace_membership(self, subscription_id: UUID, tracks: object) -> None:
                calls.append(("extracted", (subscription_id, tracks)))

            def record_result(self, result: object) -> None:
                calls.append(("result", result))

            def reconcile(self, video_id: str) -> None:
                del video_id

            def restore_intent(
                self,
                video_id: str,
                *,
                replace_existing: bool,
            ) -> None:
                del video_id, replace_existing

        executor = JobExecutor(
            job_store=store,
            base_path=tmp_path,
            catalog_service=CatalogDouble(),
        )
        subscription_id = UUID(int=9)
        extracted = object()
        result = object()

        def run_with_callbacks(
            _self: Any,
            _url: str,
            _on_progress: Any,
            _cancel_token: Any,
            _max_items: int | None,
            _no_cache: bool,
            *,
            callbacks: Any = None,
        ) -> SyncResult:
            assert callbacks is not None
            callbacks.on_extracted(extracted)
            callbacks.on_result(result)
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run",
            run_with_callbacks,
        )

        await executor._run_job(
            "test-job", "https://example.com", subscription_id=subscription_id
        )

        assert calls == [
            ("extracted", (subscription_id, extracted)),
            ("result", result),
        ]

    @pytest.mark.asyncio
    async def test_executor_keeps_legacy_sync_run_signature_without_callbacks(
        self, tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No catalog sink preserves old SyncService.run overrides."""
        store = FakeJobStore()
        executor = JobExecutor(job_store=store, base_path=tmp_path)
        calls: list[bool] = []

        def legacy_run(
            _self: Any,
            _url: str,
            _on_progress: Any,
            _cancel_token: Any,
            _max_items: int | None,
            no_cache: bool,
        ) -> SyncResult:
            calls.append(no_cache)
            return SyncResult(success=True)

        monkeypatch.setattr(
            "yubal_api.services.job_executor.SyncService.run", legacy_run
        )

        await executor._run_job("test-job", "https://example.com", no_cache=True)

        assert calls == [True]
