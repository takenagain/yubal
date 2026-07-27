"""High-level playlist download pipeline."""

import logging
from collections.abc import Callable, Iterator, Sequence
from contextlib import nullcontext
from pathlib import Path

from yubal.client import YTMusicClient, YTMusicProtocol
from yubal.config import PlaylistDownloadConfig
from yubal.exceptions import CancellationError
from yubal.models.cancel import CancelToken
from yubal.models.enums import ContentKind, DownloadStatus, SkipReason
from yubal.models.progress import ExtractProgress, PlaylistProgress
from yubal.models.results import (
    DownloadResult,
    PlaylistDownloadResult,
    aggregate_skip_reasons,
)
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal.services.artifacts import (
    ArtifactPaths,
    PlaylistArtifactsProtocol,
    PlaylistArtifactsService,
)
from yubal.services.cache import ExtractionCache
from yubal.services.download_service import DownloadService
from yubal.services.extractor import MetadataExtractorService
from yubal.services.playlist_resume_cache import (
    PlaylistResumeCache,
    PlaylistResumeSnapshot,
)
from yubal.services.replaygain import ReplayGainProtocol, ReplayGainService
from yubal.utils.filename import plan_track_output_path

logger = logging.getLogger(__name__)


class PlaylistDownloadService:
    """High-level orchestration service for complete playlist downloads.

    Pipeline Overview:
    ==================
    1. download_playlist() - Main entry point: orchestrates four-phase pipeline
                   and yields progress updates after each track/milestone
    2. _execute_extraction_phase() - Phase 1: Extracts all track metadata from
                   YouTube Music playlist, yielding progress after each track
    3. _execute_download_phase() - Phase 2: Downloads all tracks to disk using
                   yt-dlp, yielding progress after each download completion
    4. _execute_composition_phase() - Phase 3: Generates M3U playlist files and
                   saves cover art to filesystem
    5. _execute_normalization_phase() - Phase 4: Applies ReplayGain tags using
                   rsgain (optional, only if apply_replaygain is enabled)
    6. _build_final_result() - Constructs the final result object with all
                   download outcomes and artifact paths

    This service provides the recommended high-level interface for playlist
    downloads. It handles the complete workflow: extraction, downloading, and
    artifact generation. Use this when you want a complete, production-ready
    playlist download experience.

    For lower-level control, use the individual services directly
    (MetadataExtractorService, DownloadService, PlaylistArtifactsService).

    Example:
        >>> from yubal import create_playlist_downloader
        >>> from yubal.config import PlaylistDownloadConfig, DownloadConfig
        >>>
        >>> config = PlaylistDownloadConfig(
        ...     download=DownloadConfig(base_path=Path("./music"))
        ... )
        >>> service = create_playlist_downloader(config)
        >>>
        >>> # With progress updates
        >>> for progress in service.download_playlist(url):
        ...     print(f"[{progress.phase}] {progress.current}/{progress.total}")
        >>> result = service.get_result()
        >>> print(f"Downloaded: {result.success_count}")
        >>>
        >>> # Or all at once
        >>> result = service.download_playlist_all(url)
    """

    def __init__(
        self,
        config: PlaylistDownloadConfig,
        *,
        client: YTMusicProtocol | None = None,
        extractor: MetadataExtractorService | None = None,
        downloader: DownloadService | None = None,
        composer: PlaylistArtifactsProtocol | None = None,
        replaygain: ReplayGainProtocol | None = None,
        cookies_path: Path | None = None,
        on_extracted: Callable[[Sequence[TrackMetadata]], None] | None = None,
        on_result: Callable[[DownloadResult], None] | None = None,
    ) -> None:
        """Initialize the service.

        Args:
            config: Playlist download configuration.
            client: Optional YTMusic client (creates default if not provided).
            extractor: Optional extractor (creates from client if not provided).
            downloader: Optional downloader (creates from config if not provided).
            composer: Optional composer (creates default if not provided).
            replaygain: Optional ReplayGain service (creates default if not provided).
            cookies_path: Optional path to cookies.txt for authentication.
            on_extracted: Optional callback after a complete non-empty extraction.
            on_result: Optional callback for every emitted download result.
        """
        self._config = config

        # Create client if needed
        if client is None:
            client = YTMusicClient(config=config.api, cookies_path=cookies_path)

        # Create services
        self._extractor = extractor or MetadataExtractorService(
            client, download_ugc=config.download.download_ugc
        )
        self._client = client
        self._cookies_path = cookies_path
        # Media-only collaborators remain lazy so metadata-only work never
        # constructs yt-dlp, artifact, or ReplayGain services.  Explicitly
        # injected test/consumer dependencies retain their normal behavior.
        self._downloader = downloader
        self._composer = composer
        self._replaygain = replaygain
        self._cache = (
            ExtractionCache(config.cache_path)
            if config.cache_path and not config.no_cache
            else None
        )
        # Generated/capped playlists are intentionally refreshed every run.
        self._resume_cache = (
            PlaylistResumeCache(config.download.base_path)
            if config.max_items is None
            else None
        )

        # Store last result for retrieval after iteration
        self._last_result: PlaylistDownloadResult | None = None
        self._on_extracted = on_extracted
        self._on_result = on_result

    # ============================================================================
    # PUBLIC API - Main entry points for playlist downloads
    # ============================================================================

    def download_playlist(
        self,
        url: str,
        cancel_token: CancelToken | None = None,
    ) -> Iterator[PlaylistProgress]:
        """Execute complete playlist download pipeline with progress updates.

        This is the main orchestration method that runs all four phases
        sequentially while yielding progress updates. Each phase checks for
        cancellation before starting, allowing graceful cancellation between
        phases rather than mid-operation.

        Why yield progress: Long-running downloads (hundreds of tracks) need
        real-time feedback for CLI progress bars, web UI updates, or logging.
        Progress updates are yielded after each track extraction/download and
        at composition milestones.

        Pipeline phases:
        1. "extracting" - Fetch track metadata from YouTube Music API
        2. "downloading" - Download audio files via yt-dlp (respects skip logic)
        3. "composing" - Generate M3U playlist files and save cover art
        4. "normalizing" - Apply ReplayGain tags (optional, if enabled)

        Args:
            url: YouTube Music playlist URL.
            cancel_token: Optional token for cancellation support. Checked
                before each phase starts (not during individual operations).

        Yields:
            PlaylistProgress with phase indicator, counts, and phase-specific
            data (extract_progress or download_progress).

        Raises:
            CancellationError: If cancel_token.is_cancelled becomes True.
            PlaylistParseError: If URL is invalid.
            PlaylistNotFoundError: If playlist doesn't exist.
            UpstreamAPIError: If API requests fail.

        Example:
            >>> for progress in service.download_playlist(url):
            ...     if progress.phase == "extracting":
            ...         print(f"Extracting: {progress.current}/{progress.total}")
            ...     elif progress.phase == "downloading":
            ...         result = progress.download_progress.result
            ...         print(f"Downloaded: {result.track.title}")
        """
        # Check for cancellation before starting
        self._check_cancellation(cancel_token)
        self._last_result = None

        # Log pipeline start
        logger.info(
            "Starting new download",
            extra={"header": "New Download"},
        )
        logger.info("URL: %s", url)

        cache_ctx = self._cache if self._cache is not None else nullcontext()
        with cache_ctx:
            # Phase 1: Extract metadata (all URL types: track, album, playlist)
            extracted_tracks: list[TrackMetadata] = []
            playlist_info: PlaylistInfo | None = None
            last_extract_progress: ExtractProgress | None = None
            resumed = False

            snapshot = (
                self._resume_cache.load_incomplete(url, self._config.max_items)
                if self._resume_cache is not None and not self._config.no_cache
                else None
            )
            extraction = (
                self._resume_extract_phase(snapshot, cancel_token)
                if snapshot is not None
                else self._extract_phase(url, cancel_token)
            )
            resumed = snapshot is not None

            for progress, extract_progress in extraction:
                if extract_progress.track is not None:
                    extracted_tracks.append(extract_progress.track)
                    if self._cache is not None:
                        self._cache.add(extract_progress.track)
                playlist_info = extract_progress.playlist_info
                last_extract_progress = extract_progress
                yield progress

            # Early exit if no tracks found
            if not extracted_tracks or not playlist_info:
                logger.warning("No tracks extracted, nothing to download")
                self._last_result = None
                return

            if (
                not resumed
                and self._resume_cache is not None
                and last_extract_progress is not None
            ):
                cache_path = self._resume_cache.save_incomplete(
                    url=url,
                    max_items=self._config.max_items,
                    playlist_total=last_extract_progress.playlist_total,
                    skipped_by_reason=last_extract_progress.skipped_by_reason,
                    playlist_info=playlist_info,
                    tracks=extracted_tracks,
                )
                if cache_path is not None:
                    logger.info("Persisted playlist resume metadata: %s", cache_path)

            if self._on_extracted is not None:
                self._on_extracted(extracted_tracks)

            if self._config.metadata_only:
                existing_results = self._metadata_only_results(
                    extracted_tracks,
                    cancel_token,
                )
                self._last_result = self._build_final_result(
                    playlist_info,
                    existing_results,
                    ArtifactPaths(),
                )
                if self._resume_cache is not None:
                    self._resume_cache.mark_complete(url)
                logger.info("Playlist catalog complete", extra={"status": "success"})
                return

            # Phase 2: Download tracks to disk
            download_results: list[DownloadResult] = []

            for progress, result in self._download_phase(
                extracted_tracks, cancel_token
            ):
                download_results.append(result)
                if self._on_result is not None:
                    self._on_result(result)
                yield progress

            # Log download statistics
            self._log_download_stats(download_results)

            # Phase 3: Generate playlist artifacts
            artifacts = ArtifactPaths()

            for progress, phase_artifacts in self._compose_phase(
                playlist_info, download_results, cancel_token
            ):
                artifacts = phase_artifacts
                yield progress

            # Phase 4: Apply ReplayGain tags (optional)
            if self._config.apply_replaygain:
                yield from self._normalize_phase(
                    playlist_info,
                    download_results,
                    expected_count=len(extracted_tracks),
                    cancel_token=cancel_token,
                )

            # Store complete result for retrieval via get_result()
            self._last_result = self._build_final_result(
                playlist_info, download_results, artifacts
            )

            if (
                len(download_results) == len(extracted_tracks)
                and self._last_result.failed_count == 0
                and self._resume_cache is not None
            ):
                self._resume_cache.mark_complete(url)

            self._log_failed_downloads(download_results)

            kind = playlist_info.kind.value.capitalize()
            logger.info("%s download complete", kind, extra={"status": "success"})

    def download_playlist_all(
        self,
        url: str,
        cancel_token: CancelToken | None = None,
    ) -> PlaylistDownloadResult:
        """Execute complete playlist download and return final result.

        Convenience wrapper around download_playlist() that consumes all progress
        updates silently and returns only the final result. Use this when you
        don't need incremental progress updates (e.g., in tests, scripts, or
        simple CLI tools without progress bars).

        Why use this: Simpler API for cases where you just want the result
        without handling progress updates. Equivalent to consuming the
        download_playlist() iterator and calling get_result().

        Args:
            url: YouTube Music playlist URL.
            cancel_token: Optional token for cancellation support.

        Returns:
            Complete playlist download result with all download outcomes
            and generated artifact paths.

        Raises:
            ValueError: If the download yields no result (empty playlist).
            CancellationError: If cancel_token.is_cancelled becomes True.
            PlaylistParseError: If URL is invalid.
            PlaylistNotFoundError: If playlist doesn't exist.
            UpstreamAPIError: If API requests fail.

        Example:
            >>> result = service.download_playlist_all(url)
            >>> print(f"Downloaded {result.success_count} tracks")
            >>> print(f"M3U saved to: {result.m3u_path}")
        """
        # Consume iterator
        for _ in self.download_playlist(url, cancel_token):
            pass

        if self._last_result is None:
            raise ValueError("No tracks found in playlist")

        return self._last_result

    def get_result(self) -> PlaylistDownloadResult | None:
        """Retrieve the result of the most recent download operation.

        Why this exists: Allows callers to retrieve the final result after
        consuming the download_playlist() iterator. This is the recommended
        pattern for progress-driven downloads:
        1. Iterate through download_playlist() for progress updates
        2. Call get_result() to get the complete result object

        Returns:
            The last download result with all outcomes and artifact paths,
            or None if no download has completed yet.
        """
        return self._last_result

    # ============================================================================
    # CANCELLATION SUPPORT - Check and handle cancellation requests
    # ============================================================================

    def _check_cancellation(self, cancel_token: CancelToken | None) -> None:
        """Check if operation has been cancelled and raise exception if so.

        Args:
            cancel_token: Optional cancellation token to check.

        Raises:
            CancellationError: If cancel_token.is_cancelled is True.
        """
        if cancel_token and cancel_token.is_cancelled:
            raise CancellationError("Operation cancelled")

    # ============================================================================
    # PHASE 1: EXTRACTION - Fetch track metadata from YouTube Music
    # ============================================================================

    def _extract_phase(
        self,
        url: str,
        cancel_token: CancelToken | None,
    ) -> Iterator[tuple[PlaylistProgress, ExtractProgress]]:
        """Execute metadata extraction phase with progress updates.

        Fetches track metadata from the YouTube Music URL. Handles all URL types
        (single track, album, playlist). Yields (progress, extract_progress)
        tuples so the caller can collect tracks and playlist info.

        Args:
            url: YouTube Music URL (single track, album, or playlist).
            cancel_token: Optional cancellation token.

        Yields:
            Tuples of (PlaylistProgress, ExtractProgress). The caller collects
            tracks from extract_progress.track and playlist_info.
        """
        logger.info(
            "Fetching metadata",
            extra={"phase": "extracting", "phase_num": 1},
        )

        for progress in self._extractor.extract(
            url,
            max_items=self._config.max_items,
            cancel_token=cancel_token,
            cache=self._cache,
        ):
            yield (
                PlaylistProgress(
                    phase="extracting",
                    current=progress.current,
                    total=progress.total,
                    extract_progress=progress,
                ),
                progress,
            )

    def _resume_extract_phase(
        self,
        snapshot: PlaylistResumeSnapshot,
        cancel_token: CancelToken | None,
    ) -> Iterator[tuple[PlaylistProgress, ExtractProgress]]:
        """Replay persisted metadata without contacting YouTube Music."""
        self._check_cancellation(cancel_token)
        total = len(snapshot.tracks)
        logger.info(
            "Loaded resume metadata for %d tracks from disk",
            total,
            extra={"phase": "extracting", "phase_num": 1},
        )
        for current, track in enumerate(snapshot.tracks, start=1):
            self._check_cancellation(cancel_token)
            extract_progress = ExtractProgress(
                current=current,
                total=total,
                playlist_total=snapshot.playlist_total,
                skipped_by_reason=snapshot.skipped_by_reason,
                track=track,
                playlist_info=snapshot.playlist_info,
            )
            yield (
                PlaylistProgress(
                    phase="extracting",
                    current=current,
                    total=total,
                    extract_progress=extract_progress,
                ),
                extract_progress,
            )

    # ============================================================================
    # PHASE 2: DOWNLOAD - Download tracks to disk via yt-dlp
    # ============================================================================

    def _download_phase(
        self,
        tracks: list[TrackMetadata],
        cancel_token: CancelToken | None,
    ) -> Iterator[tuple[PlaylistProgress, DownloadResult]]:
        """Execute track download phase with progress updates.

        Downloads all tracks to disk using yt-dlp. Yields (progress, result)
        tuples so the caller can collect download results.

        Args:
            tracks: List of track metadata to download.
            cancel_token: Optional cancellation token (checked by DownloadService).

        Yields:
            Tuples of (PlaylistProgress, DownloadResult). The caller collects
            results into a local list.
        """
        self._check_cancellation(cancel_token)

        logger.info(
            "Downloading %d tracks",
            len(tracks),
            extra={"phase": "downloading", "phase_num": 2},
        )

        for progress in self._get_downloader().download_tracks(tracks, cancel_token):
            yield (
                PlaylistProgress(
                    phase="downloading",
                    current=progress.current,
                    total=progress.total,
                    download_progress=progress,
                ),
                progress.result,
            )

    def _log_download_stats(self, results: list[DownloadResult]) -> None:
        """Log download statistics after download phase completes."""
        success_count = sum(1 for r in results if r.status == DownloadStatus.SUCCESS)
        failed_count = sum(1 for r in results if r.status == DownloadStatus.FAILED)
        skipped_by_reason = aggregate_skip_reasons(results)

        logger.info(
            "Downloads complete",
            extra={
                "stats": {
                    "stats_type": "download",
                    "success": success_count,
                    "failed": failed_count,
                    "skipped_by_reason": {
                        k.value: v for k, v in skipped_by_reason.items()
                    },
                }
            },
        )

    def _log_failed_downloads(self, results: list[DownloadResult]) -> None:
        """Log failed downloads at the end."""
        failed = [r for r in results if r.status == DownloadStatus.FAILED]
        if not failed:
            return

        track_word = "track" if len(failed) == 1 else "tracks"
        header = f"Failed Downloads ({len(failed)} {track_word})"
        logger.warning(header, extra={"header": header})

        for result in failed:
            logger.warning(
                "%s - %s: %s",
                result.track.artist,
                result.track.title,
                result.error or "unknown error",
                extra={
                    "status": "failed",
                    "track_title": result.track.title,
                    "track_artist": result.track.artist,
                },
            )

    # ============================================================================
    # PHASE 3: COMPOSITION - Generate M3U playlists and save cover art
    # ============================================================================

    def _compose_phase(
        self,
        playlist_info: PlaylistInfo,
        results: list[DownloadResult],
        cancel_token: CancelToken | None,
    ) -> Iterator[tuple[PlaylistProgress, ArtifactPaths]]:
        """Execute playlist composition phase with progress updates.

        Generates M3U playlist files and saves cover art to disk. Yields
        (progress, ArtifactPaths) tuples so the caller can collect
        the artifact paths.

        Args:
            playlist_info: Playlist metadata for file generation.
            results: Download results to include in M3U files.
            cancel_token: Optional cancellation token.

        Yields:
            Tuples of (PlaylistProgress, ArtifactPaths).
        """
        self._check_cancellation(cancel_token)

        # Determine what we're actually generating
        is_album = playlist_info.kind == ContentKind.ALBUM
        is_track = playlist_info.kind == ContentKind.TRACK
        will_generate_m3u = self._config.generate_m3u and not (
            is_track or (self._config.skip_album_m3u and is_album)
        )
        will_save_cover = self._config.save_cover and not is_track

        # Build phase message based on what we're doing
        if will_generate_m3u or will_save_cover:
            actions = []
            if will_generate_m3u:
                actions.append("playlist file")
            if will_save_cover:
                actions.append("cover")
            message = f"Saving {' and '.join(actions)}"
        elif is_track:
            message = "Single track, no artifacts"
        else:
            message = "No artifacts to generate"

        logger.info(message, extra={"phase": "composing", "phase_num": 3})

        yield (
            PlaylistProgress(
                phase="composing",
                current=0,
                total=1,
                message=message,
            ),
            ArtifactPaths(),
        )

        artifact_paths = self._get_composer().compose(
            self._config.download.base_path,
            playlist_info,
            results,
            generate_m3u=self._config.generate_m3u,
            save_cover=self._config.save_cover,
            skip_album_m3u=self._config.skip_album_m3u,
        )

        yield (
            PlaylistProgress(
                phase="composing",
                current=1,
                total=1,
                message="Done",
            ),
            artifact_paths,
        )

    # ============================================================================
    # PHASE 4: NORMALIZATION - Apply ReplayGain tags using rsgain
    # ============================================================================

    def _normalize_phase(
        self,
        playlist_info: PlaylistInfo,
        results: list[DownloadResult],
        *,
        expected_count: int,
        cancel_token: CancelToken | None,
    ) -> Iterator[PlaylistProgress]:
        """Execute ReplayGain normalization phase with progress updates.

        Applies ReplayGain/R128 tags to successfully downloaded tracks using
        rsgain. For complete album downloads, calculates both album and track
        gain. For partial downloads or playlists, only calculates track gain.

        This phase is optional and only runs if apply_replaygain is enabled.
        All errors are non-fatal - the pipeline continues even if rsgain fails.

        Args:
            playlist_info: Playlist metadata for determining album mode.
            results: Download results to identify successful downloads.
            expected_count: Number of tracks expected (for album completeness check).
            cancel_token: Optional cancellation token.

        Yields:
            PlaylistProgress with phase="normalizing" and status messages.
        """
        self._check_cancellation(cancel_token)

        # Collect successfully downloaded files
        downloaded_files = [
            r.output_path
            for r in results
            if r.status == DownloadStatus.SUCCESS and r.output_path
        ]

        if not downloaded_files:
            logger.debug("No files to normalize")
            return

        # Determine if this is a complete album (use album mode)
        success_count = sum(1 for r in results if r.status == DownloadStatus.SUCCESS)
        is_complete_album = (
            playlist_info.kind == ContentKind.ALBUM
            and self._config.max_items is None
            and success_count == expected_count
        )

        mode_desc = "album + track gain" if is_complete_album else "track gain only"
        logger.info(
            "Applying ReplayGain (%s) to %d file(s)",
            mode_desc,
            len(downloaded_files),
            extra={"phase": "normalizing", "phase_num": 4},
        )

        yield PlaylistProgress(
            phase="normalizing",
            current=0,
            total=1,
            message=f"Applying ReplayGain ({mode_desc})...",
        )

        success = self._get_replaygain().apply_replaygain(
            downloaded_files,
            self._config.download.codec,
            album_mode=is_complete_album,
        )

        if success:
            yield PlaylistProgress(
                phase="normalizing",
                current=1,
                total=1,
                message="ReplayGain applied",
            )
        else:
            if self._config.download.strict_postprocessing:
                raise RuntimeError("ReplayGain failed during strict postprocessing")
            # Non-fatal: warn but continue
            yield PlaylistProgress(
                phase="normalizing",
                current=1,
                total=1,
                message="ReplayGain skipped (rsgain unavailable or failed)",
            )

    def _get_downloader(self) -> DownloadService:
        """Construct the media downloader only when a media phase actually starts."""
        if self._downloader is None:
            self._downloader = DownloadService(
                self._config.download,
                cookies_path=self._cookies_path,
                ytmusic_client=self._client,
            )
        return self._downloader

    def _get_composer(self) -> PlaylistArtifactsProtocol:
        """Construct artifact writing only for normal download jobs."""
        if self._composer is None:
            self._composer = PlaylistArtifactsService(
                ascii_filenames=self._config.download.ascii_filenames,
            )
        return self._composer

    def _get_replaygain(self) -> ReplayGainProtocol:
        """Construct ReplayGain processing only if a normal run needs it."""
        if self._replaygain is None:
            self._replaygain = ReplayGainService()
        return self._replaygain

    def _metadata_only_results(
        self,
        tracks: Sequence[TrackMetadata],
        cancel_token: CancelToken | None,
    ) -> list[DownloadResult]:
        """Report trustworthy existing files without constructing media services."""
        results: list[DownloadResult] = []
        for track in tracks:
            self._check_cancellation(cancel_token)
            if not track.video_id:
                continue
            planned = plan_track_output_path(
                self._config.download.base_path,
                track,
                ascii_filenames=self._config.download.ascii_filenames,
            )
            output_path = Path(f"{planned}.{self._config.download.codec.value}")
            if not self._is_trusted_regular_file(output_path):
                continue
            result = DownloadResult(
                track=track,
                status=DownloadStatus.SKIPPED,
                output_path=output_path,
                video_id_used=track.video_id,
                skip_reason=SkipReason.FILE_EXISTS,
            )
            results.append(result)
            if self._on_result is not None:
                self._on_result(result)
        return results

    def _is_trusted_regular_file(self, path: Path) -> bool:
        """Require a non-symlink regular file contained by the configured library."""
        base = self._config.download.base_path
        try:
            relative = path.relative_to(base)
        except ValueError:
            return False

        current = base
        if current.is_symlink():
            return False
        for part in relative.parts:
            current = current / part
            if current.is_symlink():
                return False

        try:
            resolved_base = base.resolve(strict=True)
            resolved_path = path.resolve(strict=True)
            resolved_path.relative_to(resolved_base)
        except (FileNotFoundError, OSError, ValueError):
            return False
        return resolved_path.is_file()

    # ============================================================================
    # RESULT CONSTRUCTION - Build final result object
    # ============================================================================

    def _build_final_result(
        self,
        playlist_info: PlaylistInfo,
        results: list[DownloadResult],
        artifacts: ArtifactPaths,
    ) -> PlaylistDownloadResult:
        """Construct final result object with all download outcomes.

        Args:
            playlist_info: Metadata about the playlist.
            results: All download results from phase 2.
            artifacts: Paths to generated playlist artifacts.

        Returns:
            Complete playlist download result.
        """
        return PlaylistDownloadResult(
            playlist_info=playlist_info,
            download_results=results,
            m3u_path=artifacts.m3u,
            cover_path=artifacts.cover,
        )
