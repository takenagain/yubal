"""Job execution orchestration service."""

import asyncio
import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from yubal import (
    AudioCodec,
    CancelToken,
    DownloadResult,
    TrackMetadata,
    cleanup_part_files,
)

from yubal_api.db.subscription import Subscription
from yubal_api.domain.enums import JobMode, JobSource, JobStatus, ProgressStep
from yubal_api.domain.job import ContentInfo, Job
from yubal_api.services.protocols import JobCreateResult, JobExecutionStore
from yubal_api.services.subscription_service import SubscriptionService
from yubal_api.services.sync_service import SyncCallbacks, SyncService

logger = logging.getLogger(__name__)

PROGRESS_COMPLETE = 100.0
DEFAULT_DRAIN_TIMEOUT_SECONDS = 30.0


@dataclass(slots=True)
class _WorkerDrainState:
    """Distinguish a timeout-triggered token from prior user cancellation."""

    cancelled_for_drain: bool = False
    was_cancelled_before_drain: bool = False
    completed_result: Any = None


class CatalogEventSink(Protocol):
    """The narrow catalog event surface required by subscription job execution."""

    def replace_membership(
        self, subscription_id: UUID, tracks: Sequence[TrackMetadata]
    ) -> None: ...

    def record_result(self, result: DownloadResult) -> object: ...

    def restore_intent(
        self,
        video_id: str,
        *,
        replace_existing: bool,
    ) -> object: ...

    def reconcile(self, video_id: str) -> object: ...


class DirectTrackService(Protocol):
    """The narrow individual-track execution surface required by the queue."""

    def download(
        self,
        video_id: str,
        cancel_token: CancelToken,
        *,
        job_id: str | None = None,
    ) -> object: ...

    def redownload(
        self,
        video_id: str,
        cancel_token: CancelToken,
        *,
        job_id: str | None = None,
    ) -> object: ...

    def recover_transactions(
        self,
        job_states: Mapping[str, tuple[JobStatus, str, bool]],
    ) -> None: ...


class JobExecutor:
    """Orchestrates job execution lifecycle.

    This executor manages background job execution with proper cleanup and
    cancellation support. Jobs run in a thread pool to avoid blocking the
    async event loop during I/O-heavy operations (yt-dlp downloads).

    Key Responsibilities:
        - Background task lifecycle (creation, tracking, cleanup)
        - Cancellation via CancelToken registry
        - Timeout enforcement via asyncio.timeout
        - Job queue continuation (starts next pending job when one completes)
        - Progress callback wiring to update job store

    Architecture Notes:
        - Uses JobExecutionStore protocol for persistence (ISP compliance)
        - CancelToken is the single source of truth for cancellation
        - Tasks are tracked in a set to prevent garbage collection
    """

    def __init__(
        self,
        job_store: JobExecutionStore,
        base_path: Path,
        audio_format: AudioCodec = AudioCodec.OPUS,
        audio_quality: int = 0,
        cookies_path: Path | None = None,
        fetch_lyrics: bool = True,
        ytmusic_lyrics_fallback: bool = True,
        apply_replaygain: bool = False,
        ascii_filenames: bool = False,
        download_ugc: bool = False,
        subscription_service: SubscriptionService | None = None,
        catalog_service: CatalogEventSink | None = None,
        track_download_service: DirectTrackService | None = None,
        cache_path: Path | None = None,
        job_timeout: float = 1800,
        ytdlp_sleep_requests_seconds: float = 0.0,
        ytdlp_sleep_interval_seconds: float = 0.0,
        ytdlp_max_sleep_interval_seconds: float = 0.0,
        ytdlp_max_retries: int = 3,
        ytdlp_retry_backoff_base_seconds: float = 1.0,
        ytdlp_retry_backoff_max_seconds: float = 30.0,
        ytmusicapi_sleep_min_seconds: float = 0.0,
        ytmusicapi_sleep_max_seconds: float = 0.0,
        ytmusicapi_request_timeout_seconds: float = 30.0,
        ytmusicapi_max_retries: int = 3,
        ytmusicapi_retry_backoff_base_seconds: float = 1.0,
        ytmusicapi_retry_backoff_max_seconds: float = 30.0,
    ) -> None:
        """Initialize the job executor.

        Args:
            job_store: Store for job persistence (protocol-based for testability).
            base_path: Base directory for downloaded files.
            audio_format: Target audio format (opus, mp3, m4a).
            audio_quality: Audio quality (0 = best, 10 = worst).
            cookies_path: Optional path to cookies.txt for authenticated requests.
            fetch_lyrics: Whether to fetch lyrics from lrclib.net.
            ytmusic_lyrics_fallback: Whether to fall back to YouTube Music lyrics
                when lrclib.net has no match.
            apply_replaygain: Whether to apply ReplayGain tags using rsgain.
            ascii_filenames: Whether to transliterate unicode to ASCII in filenames.
            download_ugc: Whether to download UGC tracks to _Unofficial folder.
            subscription_service: Optional service to update subscription metadata.
            catalog_service: Optional service persisting subscription catalog events.
            cache_path: Optional directory for extraction cache.
            job_timeout: Maximum execution time per job in seconds.
        """
        self._job_store = job_store
        self._base_path = base_path
        self._audio_format = audio_format
        self._audio_quality = audio_quality
        self._cookies_path = cookies_path
        self._fetch_lyrics = fetch_lyrics
        self._ytmusic_lyrics_fallback = ytmusic_lyrics_fallback
        self._apply_replaygain = apply_replaygain
        self._ascii_filenames = ascii_filenames
        self._download_ugc = download_ugc
        self._subscription_service = subscription_service
        self._catalog_service = catalog_service
        self._track_download_service = track_download_service
        self._cache_path = cache_path
        self._job_timeout = job_timeout
        self._ytdlp_sleep_requests_seconds = ytdlp_sleep_requests_seconds
        self._ytdlp_sleep_interval_seconds = ytdlp_sleep_interval_seconds
        self._ytdlp_max_sleep_interval_seconds = ytdlp_max_sleep_interval_seconds
        self._ytdlp_max_retries = ytdlp_max_retries
        self._ytdlp_retry_backoff_base_seconds = ytdlp_retry_backoff_base_seconds
        self._ytdlp_retry_backoff_max_seconds = ytdlp_retry_backoff_max_seconds
        self._ytmusicapi_sleep_min_seconds = ytmusicapi_sleep_min_seconds
        self._ytmusicapi_sleep_max_seconds = ytmusicapi_sleep_max_seconds
        self._ytmusicapi_request_timeout_seconds = ytmusicapi_request_timeout_seconds
        self._ytmusicapi_max_retries = ytmusicapi_max_retries
        self._ytmusicapi_retry_backoff_base_seconds = (
            ytmusicapi_retry_backoff_base_seconds
        )
        self._ytmusicapi_retry_backoff_max_seconds = (
            ytmusicapi_retry_backoff_max_seconds
        )

        # Track background tasks to prevent GC during execution
        self._background_tasks: set[asyncio.Task[Any]] = set()
        # Map job_id -> CancelToken for cancellation support
        self._cancel_tokens: dict[str, CancelToken] = {}
        # Graceful process shutdown must not advance the durable FIFO queue.
        self._shutting_down = False

    def create_and_start_job(
        self,
        url: str,
        max_items: int | None = None,
        source: JobSource = JobSource.MANUAL,
        subscription_id: UUID | None = None,
        no_cache: bool = False,
        mode: JobMode = JobMode.DOWNLOAD,
        track_video_id: str | None = None,
        replace_existing: bool = False,
    ) -> JobCreateResult | None:
        """Create a new job and start it if ready.

        This is the primary entry point for job creation. It handles:
        - Creating the job with proper audio format from settings
        - Starting the job if a slot is available

        Args:
            url: The URL to download content from.
            max_items: Maximum number of items to download (None for all).
            source: Source of the job (manual API call or scheduler).
            subscription_id: Optional subscription that triggered this job.
            no_cache: Ignore existing metadata caches for this job.

        Returns:
            The atomic durable enqueue outcome, or None if queue is full.
        """
        result = self._job_store.create(
            url,
            self._audio_format,
            max_items,
            source,
            subscription_id,
            no_cache,
            mode,
            track_video_id,
            replace_existing,
        )
        if result is None:
            return None

        if result.should_start:
            self.start_job(result.job)

        return result

    def create_track_job(
        self,
        *,
        subscription_id: UUID,
        video_id: str,
        replace_existing: bool,
    ) -> JobCreateResult | None:
        """Enqueue one canonical track download or stronger atomic replacement."""
        return self.create_and_start_job(
            f"https://music.youtube.com/watch?v={video_id}",
            source=JobSource.MANUAL,
            subscription_id=subscription_id,
            mode=JobMode.DOWNLOAD,
            track_video_id=video_id,
            replace_existing=replace_existing,
        )

    def create_catalog_job(self, subscription: Subscription) -> JobCreateResult | None:
        """Enqueue one metadata-only refresh using the subscription's saved intent."""
        return self.create_and_start_job(
            subscription.url,
            max_items=subscription.max_items,
            source=JobSource.MANUAL,
            subscription_id=subscription.id,
            mode=JobMode.CATALOG,
        )

    def start_job(self, job: Job) -> None:
        """Start a job as a background task.

        The task is tracked to prevent garbage collection and will
        automatically trigger the next pending job when complete.

        Args:
            job: The job to start executing.
        """
        if job.id in self._cancel_tokens:
            logger.warning("Ignoring duplicate job dispatch: %s", job.id[:8])
            return
        if job.status is not JobStatus.PENDING:
            self._job_store.release_active(job.id)
            return
        if self._shutting_down:
            # A scheduler callback can race with process teardown after claiming
            # the slot.  Leave the durable row pending for next startup.
            self._job_store.release_active(job.id)
            return

        cancel_token = CancelToken()
        self._cancel_tokens[job.id] = cancel_token
        try:
            task = asyncio.create_task(
                self._run_job(
                    job.id,
                    job.url,
                    job.max_items,
                    job.subscription_id,
                    job.no_cache,
                    job.mode,
                    job.track_video_id,
                    job.replace_existing,
                    cancel_token=cancel_token,
                ),
                name=f"job-{job.id[:8]}",  # Helpful for debugging
            )
        except BaseException:
            self._cancel_tokens.pop(job.id, None)
            raise
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    def resume_pending_jobs(self) -> Job | None:
        """Claim and launch the oldest recovered pending job, if any.

        Startup calls this only after the durable store has normalized interrupted
        work.  The store's active-slot claim keeps this operation serial even if
        another caller attempts to start work at the same time.
        """
        if self._shutting_down:
            return None
        job = self._job_store.pop_next_pending()
        if job is not None:
            self.start_job(job)
        return job

    def recover_track_transactions(self, jobs: Sequence[Job]) -> None:
        """Resolve filesystem transactions against normalized durable jobs."""
        service = self._track_download_service
        if service is None:
            return
        service.recover_transactions(
            {
                job.id: (
                    job.status,
                    job.track_video_id,
                    job.replace_existing,
                )
                for job in jobs
                if job.track_video_id is not None
            }
        )

    def reconcile_terminal_track_intents(self, jobs: Sequence[Job]) -> None:
        """Replay each track's latest durable catalog intent in FIFO order."""
        catalog = self._catalog_service
        if catalog is None:
            return

        latest_by_track: dict[str, Job] = {}
        for job in jobs:
            if job.track_video_id is not None:
                latest_by_track.pop(job.track_video_id, None)
                latest_by_track[job.track_video_id] = job
        for video_id, job in latest_by_track.items():
            if job.status is JobStatus.PENDING:
                catalog.restore_intent(
                    video_id,
                    replace_existing=job.replace_existing,
                )
            elif job.status.is_finished:
                catalog.reconcile(video_id)

    def cancel_job(self, job_id: str) -> bool:
        """Signal cancellation for a running job.

        This sets the cancel token which will be checked during download.
        The actual job status update happens in _run_job when it detects
        the cancellation.

        Args:
            job_id: ID of the job to cancel.

        Returns:
            True if a cancel token existed (job was running), False otherwise.
        """
        token = self._cancel_tokens.get(job_id)
        if token is None:
            return False

        token.cancel()
        logger.info("Job cancellation requested: %s", job_id[:8])
        return True

    def reconcile_cancelled_track(self, video_id: str) -> None:
        """Clear queued/replacing when cancellation happened before dispatch."""
        catalog = self._catalog_service
        if catalog is None:
            return
        try:
            catalog.reconcile(video_id)
        except Exception:
            logger.exception("Could not reconcile cancelled individual-track intent")

    def cancel_all_jobs(self) -> int:
        """Cancel all running jobs. Used during shutdown.

        Returns:
            Number of jobs that were signalled for cancellation.
        """
        tokens = list(self._cancel_tokens.values())
        for token in tokens:
            token.cancel()
        return len(tokens)

    def begin_shutdown(self) -> int:
        """Cancel active task tokens without marking durable jobs cancelled.

        User-requested cancellation is persisted by the jobs API.  Process
        shutdown is different: interrupted work remains recoverable after the
        next startup, and cleanup must not hand the worker slot to another job.
        """
        self._shutting_down = True
        return self.cancel_all_jobs()

    async def drain(
        self, timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS
    ) -> bool:
        """Await currently running workers after shutdown without hanging forever.

        Call :meth:`begin_shutdown` first so no completed worker can hand work
        to the next queued job.  A timeout leaves resource cleanup to the caller:
        closing shared services while a worker is still running is unsafe.

        Returns:
            ``True`` when every currently tracked worker completed, otherwise
            ``False`` after the bounded wait elapsed.
        """
        tasks = tuple(self._background_tasks)
        if not tasks:
            return True

        joined_tasks = asyncio.gather(*tasks, return_exceptions=True)
        try:
            await asyncio.wait_for(
                asyncio.shield(joined_tasks),
                timeout=timeout_seconds,
            )
        except TimeoutError:
            logger.warning("Timed out waiting for %d job worker(s) to stop", len(tasks))
            return False
        return True

    async def _run_job(
        self,
        job_id: str,
        url: str,
        max_items: int | None = None,
        subscription_id: UUID | None = None,
        no_cache: bool = False,
        mode: JobMode = JobMode.DOWNLOAD,
        track_video_id: str | None = None,
        replace_existing: bool = False,
        *,
        cancel_token: CancelToken | None = None,
    ) -> None:
        """Background task that runs the sync operation."""
        registered_token = self._cancel_tokens.get(job_id)
        if registered_token is not None:
            if cancel_token is None or registered_token is not cancel_token:
                logger.warning("Ignoring duplicate job task: %s", job_id[:8])
                return
        else:
            cancel_token = cancel_token or CancelToken()
            self._cancel_tokens[job_id] = cancel_token
        assert cancel_token is not None
        worker_drain = _WorkerDrainState()
        pending_track_result: Any = None

        try:
            current = self._job_store.get(job_id)
            if (
                self._shutting_down
                or cancel_token.is_cancelled
                or current is None
                or current.status is not JobStatus.PENDING
            ):
                cancel_token.cancel()
                return

            async with asyncio.timeout(self._job_timeout):
                fetching = self._job_store.transition(
                    job_id,
                    JobStatus.FETCHING_INFO,
                    started_at=datetime.now(UTC),
                )
                if fetching is None or fetching.status is not JobStatus.FETCHING_INFO:
                    return

                if track_video_id is not None:
                    track_service = self._track_download_service
                    if track_service is None:
                        raise RuntimeError("individual-track service is not configured")
                    downloading = self._job_store.transition(
                        job_id,
                        JobStatus.DOWNLOADING,
                    )
                    if (
                        downloading is None
                        or downloading.status is not JobStatus.DOWNLOADING
                    ):
                        return
                    operation = (
                        track_service.redownload
                        if replace_existing
                        else track_service.download
                    )
                    pending_track_result = await self._drainable_to_thread(
                        cancel_token,
                        worker_drain,
                        operation,
                        track_video_id,
                        cancel_token,
                        job_id=job_id,
                    )
                    if cancel_token.is_cancelled:
                        durable_result = self._job_store.get(job_id)
                    else:
                        durable_result = self._job_store.transition(
                            job_id,
                            JobStatus.COMPLETED,
                            progress=PROGRESS_COMPLETE,
                        )
                    if (
                        durable_result is not None
                        and durable_result.status is JobStatus.COMPLETED
                    ):
                        await self._resolve_track_result(
                            pending_track_result,
                            finalize=True,
                            cancel_token=cancel_token,
                        )
                    else:
                        await self._resolve_track_result(
                            pending_track_result,
                            finalize=False,
                            cancel_token=cancel_token,
                        )
                    pending_track_result = None
                    return

                # Create progress callback that updates job store
                loop = asyncio.get_running_loop()

                def on_progress(
                    step: ProgressStep,
                    _message: str,
                    progress: float | None,
                    details: dict[str, Any] | None,
                ) -> None:
                    if cancel_token.is_cancelled:
                        return

                    status = self._step_to_status(step)
                    content_info = (
                        self._parse_content_info(details) if details else None
                    )

                    # Skip terminal states - handled by result
                    if status in (JobStatus.COMPLETED, JobStatus.FAILED):
                        return

                    loop.call_soon_threadsafe(
                        partial(
                            self._job_store.transition,
                            job_id,
                            status,
                            progress=progress,
                            content_info=content_info,
                        )
                    )

                # Run sync in thread pool
                callbacks = None
                catalog_service = self._catalog_service
                if subscription_id is not None and catalog_service is not None:

                    def on_extracted(tracks: Sequence[TrackMetadata]) -> None:
                        catalog_service.replace_membership(subscription_id, tracks)

                    def on_result(result: DownloadResult) -> None:
                        catalog_service.record_result(result)

                    callbacks = SyncCallbacks(
                        on_extracted=on_extracted,
                        on_result=on_result,
                    )
                sync_service = SyncService(
                    self._base_path,
                    self._audio_format,
                    self._cookies_path,
                    self._fetch_lyrics,
                    self._ytmusic_lyrics_fallback,
                    self._apply_replaygain,
                    self._ascii_filenames,
                    self._download_ugc,
                    self._cache_path,
                    self._audio_quality,
                    self._ytdlp_sleep_requests_seconds,
                    self._ytdlp_sleep_interval_seconds,
                    self._ytdlp_max_sleep_interval_seconds,
                    self._ytdlp_max_retries,
                    self._ytdlp_retry_backoff_base_seconds,
                    self._ytdlp_retry_backoff_max_seconds,
                    self._ytmusicapi_sleep_min_seconds,
                    self._ytmusicapi_sleep_max_seconds,
                    self._ytmusicapi_request_timeout_seconds,
                    self._ytmusicapi_max_retries,
                    self._ytmusicapi_retry_backoff_base_seconds,
                    self._ytmusicapi_retry_backoff_max_seconds,
                )
                run_kwargs: dict[str, Any] = {}
                if callbacks is not None:
                    run_kwargs["callbacks"] = callbacks
                if mode is JobMode.CATALOG:
                    run_kwargs["metadata_only"] = True
                result = await self._drainable_to_thread(
                    cancel_token,
                    worker_drain,
                    sync_service.run,
                    url,
                    on_progress,
                    cancel_token,
                    max_items,
                    no_cache,
                    **run_kwargs,
                )

                # Handle result (cancelled status already set by cancel_job API)
                if cancel_token.is_cancelled:
                    pass  # Status already set, cleanup happens in finally block
                elif result.success:
                    self._job_store.transition(
                        job_id,
                        JobStatus.COMPLETED,
                        progress=PROGRESS_COMPLETE,
                        content_info=result.content_info,
                        download_stats=(
                            None if mode is JobMode.CATALOG else result.download_stats
                        ),
                    )
                    # Update subscription metadata with latest info from YouTube Music
                    if (
                        self._subscription_service
                        and subscription_id
                        and result.content_info
                        and result.content_info.title
                    ):
                        self._subscription_service.update(
                            subscription_id,
                            {
                                "name": result.content_info.title,
                                "thumbnail_url": result.content_info.thumbnail_url,
                            },
                        )
                else:
                    error_msg = result.error or "Unknown error"
                    logger.error("Job %s failed: %s", job_id[:8], error_msg)
                    self._job_store.transition(job_id, JobStatus.FAILED)

        except TimeoutError:
            logger.warning(
                "Job %s timed out after %g seconds", job_id[:8], self._job_timeout
            )
            preserve_for_recovery = (
                self._shutting_down
                or worker_drain.was_cancelled_before_drain
                or (not worker_drain.cancelled_for_drain and cancel_token.is_cancelled)
            )
            cancel_token.cancel()
            if not preserve_for_recovery:
                self._job_store.transition(job_id, JobStatus.FAILED)

        except Exception as e:
            if self._shutting_down or cancel_token.is_cancelled:
                logger.info("Job %s interrupted during shutdown: %s", job_id[:8], e)
            else:
                logger.exception("Job %s failed with error: %s", job_id[:8], e)
                self._job_store.transition(job_id, JobStatus.FAILED)

        finally:
            late_track_result = pending_track_result or worker_drain.completed_result
            if late_track_result is not None:
                try:
                    await self._resolve_track_result(
                        late_track_result,
                        finalize=False,
                        cancel_token=cancel_token,
                    )
                except BaseException:
                    logger.exception(
                        "Could not abort unresolved individual-track install"
                    )

            # Clean up .part files if job was cancelled
            if cancel_token.is_cancelled:
                cleaned = cleanup_part_files(self._base_path)
                if cleaned:
                    logger.info("Cleaned up %d partial download(s)", cleaned)

            if self._cancel_tokens.get(job_id) is cancel_token:
                self._cancel_tokens.pop(job_id, None)

            # Release active job slot AFTER cleanup.  A graceful process shutdown
            # deliberately leaves the next durable job pending for startup.
            self._job_store.release_active(job_id)
            if not self._shutting_down:
                self._start_next_pending()

    @staticmethod
    async def _drainable_to_thread(
        cancel_token: CancelToken,
        drain_state: _WorkerDrainState,
        function: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Run blocking work without letting task cancellation orphan its thread.

        ``asyncio.timeout`` cancels the awaiting task, but Python cannot terminate a
        thread that is already running.  Shielding an explicit worker task lets the
        executor set Yubal's cooperative token and then join the real worker before
        the serial queue slot is released.
        """
        worker = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            drain_state.was_cancelled_before_drain = cancel_token.is_cancelled
            drain_state.cancelled_for_drain = True
            cancel_token.cancel()
            while not worker.done():
                try:
                    await asyncio.shield(worker)
                except asyncio.CancelledError:
                    # Repeated task cancellation still cannot release the serial slot
                    # while blocking work is alive.
                    cancel_token.cancel()
                except BaseException:
                    break
            if worker.done() and not worker.cancelled():
                try:
                    drain_state.completed_result = worker.result()
                except BaseException:
                    # Timeout/cancellation remains the lifecycle result. Retrieving the
                    # exception here also prevents an unobserved-task warning.
                    pass
            raise

    async def _resolve_track_result(
        self,
        result: Any,
        *,
        finalize: bool,
        cancel_token: CancelToken,
    ) -> None:
        """Drain one filesystem commit/abort action despite task cancellation."""
        action = getattr(result, "finalize" if finalize else "abort", None)
        if not callable(action):
            return
        await self._drainable_to_thread(
            cancel_token,
            _WorkerDrainState(),
            action,
        )

    @staticmethod
    def _step_to_status(step: ProgressStep) -> JobStatus:
        """Map progress step to job status."""
        return {
            ProgressStep.FETCHING_INFO: JobStatus.FETCHING_INFO,
            ProgressStep.DOWNLOADING: JobStatus.DOWNLOADING,
            ProgressStep.IMPORTING: JobStatus.IMPORTING,
            ProgressStep.COMPLETED: JobStatus.COMPLETED,
            ProgressStep.FAILED: JobStatus.FAILED,
        }.get(step, JobStatus.DOWNLOADING)

    @staticmethod
    def _parse_content_info(details: dict[str, Any]) -> ContentInfo | None:
        """Extract content info from details dict."""
        if data := details.get("content_info"):
            try:
                return ContentInfo(**data)
            except (TypeError, ValueError) as e:
                logger.warning("Failed to parse content info: %s", e)
        return None

    def _start_next_pending(self) -> None:
        """Start the next pending job if any."""
        if next_job := self._job_store.pop_next_pending():
            self.start_job(next_job)
