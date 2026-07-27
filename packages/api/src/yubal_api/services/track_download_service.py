"""Safe individual-track download and atomic replacement orchestration."""

import logging
import os
import shutil
import stat
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from tempfile import TemporaryDirectory
from typing import Protocol

from yubal import (
    APIConfig,
    AudioCodec,
    CancellationError,
    CancelToken,
    DownloadConfig,
    DownloadResult,
    DownloadStatus,
    PlaylistDownloadConfig,
    SkipReason,
    create_playlist_downloader,
)

from yubal_api.db.track import TrackRecord
from yubal_api.services.catalog_service import (
    AudioProber,
    AudioProperties,
    CatalogService,
    probe_audio,
)

logger = logging.getLogger(__name__)

_WATCH_URL = "https://music.youtube.com/watch?v={video_id}"
_CODEC_FAMILIES: dict[AudioCodec, frozenset[str]] = {
    AudioCodec.OPUS: frozenset({"opus", "ogg", "oggopus"}),
    AudioCodec.MP3: frozenset({"mp3", "mpeg", "mpeg3"}),
    AudioCodec.M4A: frozenset({"m4a", "mp4", "aac", "alac"}),
}


class TrackDownloadError(RuntimeError):
    """An individual track could not be downloaded or safely replaced."""


class TrackCatalog(Protocol):
    """Catalog operations required by individual-track execution."""

    def get(self, video_id: str) -> TrackRecord | None: ...

    def probe_existing(self, video_id: str, path: Path) -> TrackRecord: ...

    def record_failure(self, video_id: str, error: str) -> TrackRecord: ...

    def restore_downloaded(self, video_id: str) -> TrackRecord: ...


class SingleTrackPipeline(Protocol):
    """Full-metadata single-track extraction/download boundary."""

    def run(
        self,
        url: str,
        base_path: Path,
        cancel_token: CancelToken,
        *,
        strict_postprocessing: bool,
    ) -> DownloadResult: ...


AtomicReplacer = Callable[[Path, Path], None]


@dataclass(frozen=True, slots=True)
class TrackDownloadOutcome:
    """Verified local result of one direct-track job."""

    video_id: str
    output_path: Path
    audio: AudioProperties
    replaced: bool


@dataclass(frozen=True, slots=True)
class YubalTrackPipeline:
    """Build the normal Yubal single-track pipeline with production settings."""

    audio_format: AudioCodec
    audio_quality: int = 0
    cookies_path: Path | None = None
    fetch_lyrics: bool = True
    ytmusic_lyrics_fallback: bool = True
    apply_replaygain: bool = False
    ascii_filenames: bool = False
    download_ugc: bool = False
    ytdlp_sleep_requests_seconds: float = 0.0
    ytdlp_sleep_interval_seconds: float = 0.0
    ytdlp_max_sleep_interval_seconds: float = 0.0
    ytdlp_max_retries: int = 3
    ytdlp_retry_backoff_base_seconds: float = 1.0
    ytdlp_retry_backoff_max_seconds: float = 30.0
    ytmusicapi_sleep_min_seconds: float = 0.0
    ytmusicapi_sleep_max_seconds: float = 0.0
    ytmusicapi_request_timeout_seconds: float = 30.0
    ytmusicapi_max_retries: int = 3
    ytmusicapi_retry_backoff_base_seconds: float = 1.0
    ytmusicapi_retry_backoff_max_seconds: float = 30.0

    def run(
        self,
        url: str,
        base_path: Path,
        cancel_token: CancelToken,
        *,
        strict_postprocessing: bool,
    ) -> DownloadResult:
        """Re-extract exact source metadata, then inspect the emitted track result."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(
                base_path=base_path,
                codec=self.audio_format,
                quality=self.audio_quality,
                quiet=True,
                fetch_lyrics=self.fetch_lyrics,
                ytmusic_lyrics_fallback=self.ytmusic_lyrics_fallback,
                ascii_filenames=self.ascii_filenames,
                download_ugc=self.download_ugc,
                request_sleep_seconds=self.ytdlp_sleep_requests_seconds,
                download_sleep_min_seconds=self.ytdlp_sleep_interval_seconds,
                download_sleep_max_seconds=self.ytdlp_max_sleep_interval_seconds,
                max_retries=self.ytdlp_max_retries,
                retry_backoff_base_seconds=self.ytdlp_retry_backoff_base_seconds,
                retry_backoff_max_seconds=self.ytdlp_retry_backoff_max_seconds,
                strict_postprocessing=strict_postprocessing,
            ),
            generate_m3u=False,
            save_cover=False,
            max_items=1,
            apply_replaygain=self.apply_replaygain,
            cache_path=None,
            no_cache=True,
            api=APIConfig(
                request_sleep_min_seconds=self.ytmusicapi_sleep_min_seconds,
                request_sleep_max_seconds=self.ytmusicapi_sleep_max_seconds,
                request_timeout_seconds=self.ytmusicapi_request_timeout_seconds,
                max_retries=self.ytmusicapi_max_retries,
                retry_backoff_base_seconds=self.ytmusicapi_retry_backoff_base_seconds,
                retry_backoff_max_seconds=self.ytmusicapi_retry_backoff_max_seconds,
            ),
        )
        downloader = create_playlist_downloader(
            config,
            cookies_path=self.cookies_path,
        )
        for _progress in downloader.download_playlist(url, cancel_token):
            pass
        result = downloader.get_result()
        if result is None or len(result.download_results) != 1:
            raise TrackDownloadError(
                "single-track pipeline did not emit exactly one download result"
            )
        return result.download_results[0]


class TrackDownloadService:
    """Download missing catalog tracks and atomically replace verified originals."""

    def __init__(
        self,
        catalog: TrackCatalog,
        base_path: Path,
        audio_format: AudioCodec,
        pipeline: SingleTrackPipeline,
        *,
        audio_prober: AudioProber = probe_audio,
        atomic_replacer: AtomicReplacer = os.replace,
    ) -> None:
        self._catalog = catalog
        self._base_path = base_path
        self._audio_format = audio_format
        self._pipeline = pipeline
        self._audio_prober = audio_prober
        self._atomic_replacer = atomic_replacer

    @property
    def base_path(self) -> Path:
        """Configured library root, exposed for service-wiring diagnostics."""
        return self._base_path

    @property
    def audio_format(self) -> AudioCodec:
        """Configured target codec, exposed for service-wiring diagnostics."""
        return self._audio_format

    @property
    def pipeline(self) -> SingleTrackPipeline:
        """Configured full-metadata pipeline, exposed for wiring diagnostics."""
        return self._pipeline

    def download(
        self, video_id: str, cancel_token: CancelToken
    ) -> TrackDownloadOutcome:
        """Download a missing track, or verify and skip its trusted local file."""
        track = self._require_track(video_id)
        target = self._persisted_target(track)
        existing = self._trusted_existing_target(target) if target is not None else None
        try:
            self._check_cancelled(cancel_token)
            if existing is not None:
                audio = self._probe_configured_audio(existing)
                self._catalog.probe_existing(video_id, existing)
                return TrackDownloadOutcome(video_id, existing, audio, replaced=False)
            return self._download_missing(video_id, cancel_token)
        except CancellationError:
            if existing is not None:
                self._restore_downloaded(video_id)
            raise
        except Exception as exc:
            self._record_failure(video_id, exc)
            raise

    def redownload(
        self, video_id: str, cancel_token: CancelToken
    ) -> TrackDownloadOutcome:
        """Replace a trusted original through private same-filesystem staging."""
        track = self._require_track(video_id)
        target = self._persisted_target(track)
        existing = self._trusted_existing_target(target) if target is not None else None
        if existing is None:
            return self.download(video_id, cancel_token)

        try:
            return self._replace_existing(video_id, existing, cancel_token)
        except CancellationError:
            self._restore_downloaded(video_id)
            raise
        except Exception as exc:
            self._record_failure(video_id, exc)
            raise

    def _download_missing(
        self, video_id: str, cancel_token: CancelToken
    ) -> TrackDownloadOutcome:
        self._check_cancelled(cancel_token)
        result = self._pipeline.run(
            _WATCH_URL.format(video_id=video_id),
            self._base_path,
            cancel_token,
            strict_postprocessing=False,
        )
        self._check_cancelled(cancel_token)
        output = self._successful_output(result)
        trusted = self._trusted_pipeline_output(output, self._base_path)
        audio = self._probe_configured_audio(trusted)
        self._check_cancelled(cancel_token)
        self._catalog.probe_existing(video_id, trusted)
        return TrackDownloadOutcome(video_id, trusted, audio, replaced=False)

    def _replace_existing(
        self,
        video_id: str,
        target: Path,
        cancel_token: CancelToken,
    ) -> TrackDownloadOutcome:
        self._check_cancelled(cancel_token)
        original_identity = self._identity(target)
        with TemporaryDirectory(
            prefix=".yubal-replace-",
            dir=target.parent,
        ) as temporary:
            staging = Path(temporary)
            installed = False
            backup: Path | None = None
            try:
                result = self._pipeline.run(
                    _WATCH_URL.format(video_id=video_id),
                    staging,
                    cancel_token,
                    strict_postprocessing=True,
                )
                self._check_cancelled(cancel_token)
                reported_output = self._successful_output(result)
                staged = self._single_staged_audio(staging, reported_output)
                self._check_cancelled(cancel_token)
                audio = self._probe_configured_audio(staged)
                self._check_cancelled(cancel_token)
                if self._identity(target) != original_identity:
                    raise TrackDownloadError(
                        "replacement target changed while staging audio"
                    )

                backup = staging / f".original-backup.{self._audio_format.value}"
                self._backup_original(target, backup)
                self._check_cancelled(cancel_token)
                self._atomic_replacer(staged, target)
                installed = True
                self._check_cancelled(cancel_token)
                self._catalog.probe_existing(video_id, target)
                return TrackDownloadOutcome(video_id, target, audio, replaced=True)
            except BaseException:
                if installed and backup is not None:
                    self._restore_original(backup, target)
                raise

    def _require_track(self, video_id: str) -> TrackRecord:
        track = self._catalog.get(video_id)
        if track is None:
            raise KeyError(f"unknown catalog track: {video_id}")
        return track

    def _persisted_target(self, track: TrackRecord) -> Path | None:
        raw = track.output_path
        if raw is None:
            return None
        if "\x00" in raw or "\\" in raw:
            raise TrackDownloadError("persisted output path is invalid")
        posix = PurePosixPath(raw)
        windows = PureWindowsPath(raw)
        if (
            raw in {"", "."}
            or posix.is_absolute()
            or windows.is_absolute()
            or bool(windows.drive)
            or bool(windows.root)
            or any(part in {".", ".."} for part in posix.parts)
            or posix.as_posix() != raw
        ):
            raise TrackDownloadError(
                "persisted output path must be canonical and library-relative"
            )
        expected_suffix = f".{self._audio_format.value}"
        if posix.suffix.casefold() != expected_suffix:
            raise TrackDownloadError(
                "persisted output path suffix does not match configured codec"
            )
        return self._base_path.joinpath(*posix.parts)

    def _trusted_existing_target(self, target: Path | None) -> Path | None:
        if target is None:
            return None
        self._reject_symlink_components(target)
        if not target.exists():
            return None
        if not target.is_file():
            raise TrackDownloadError("replacement target must be a regular file")
        return self._contained_resolved(target, self._base_path)

    def _trusted_pipeline_output(self, output: Path, root: Path) -> Path:
        if output.is_symlink():
            raise TrackDownloadError("pipeline output must not be a symlink")
        self._reject_symlink_components(output, root=root)
        if not output.is_file():
            raise TrackDownloadError("pipeline output must be a regular file")
        resolved = self._contained_resolved(output, root)
        expected_suffix = f".{self._audio_format.value}"
        if resolved.suffix.casefold() != expected_suffix:
            raise TrackDownloadError(
                "pipeline output suffix does not match configured codec"
            )
        return resolved

    def _single_staged_audio(self, staging: Path, reported_output: Path) -> Path:
        expected_suffix = f".{self._audio_format.value}"
        candidates = [
            path
            for path in staging.rglob("*")
            if path.suffix.casefold() == expected_suffix
        ]
        if len(candidates) != 1:
            raise TrackDownloadError(
                "staged download must contain exactly one configured audio file"
            )
        staged = candidates[0]
        try:
            trusted = self._trusted_pipeline_output(staged, staging)
        except TrackDownloadError as exc:
            raise TrackDownloadError(
                "staged audio is not a trusted regular file"
            ) from exc
        try:
            reported = reported_output.resolve(strict=True)
        except (FileNotFoundError, OSError) as exc:
            raise TrackDownloadError("reported staged output is missing") from exc
        if trusted != reported:
            raise TrackDownloadError("reported staged output does not match audio file")
        return trusted

    @staticmethod
    def _successful_output(result: DownloadResult) -> Path:
        accepted_skip = (
            result.status is DownloadStatus.SKIPPED
            and result.skip_reason is SkipReason.FILE_EXISTS
        )
        if (
            result.status is not DownloadStatus.SUCCESS and not accepted_skip
        ) or result.output_path is None:
            raise TrackDownloadError(result.error or "single-track pipeline failed")
        return result.output_path

    def _probe_configured_audio(self, path: Path) -> AudioProperties:
        audio = self._audio_prober(path)
        codec = (audio.codec or "").casefold().replace("-", "").replace("_", "")
        if codec not in _CODEC_FAMILIES[self._audio_format]:
            raise TrackDownloadError(
                "measured audio codec does not match configured codec"
            )
        return audio

    def _reject_symlink_components(
        self, path: Path, *, root: Path | None = None
    ) -> None:
        root = root or self._base_path
        try:
            relative = path.relative_to(root)
        except ValueError as exc:
            raise TrackDownloadError(
                "path is not contained by the configured root"
            ) from exc
        current = root
        if current.is_symlink():
            raise TrackDownloadError("configured root must not be a symlink")
        for part in relative.parts:
            current = current / part
            if current.is_symlink():
                raise TrackDownloadError("path contains a symlink")

    @staticmethod
    def _contained_resolved(path: Path, root: Path) -> Path:
        try:
            resolved_root = root.resolve(strict=True)
            resolved = path.resolve(strict=True)
            resolved.relative_to(resolved_root)
        except (FileNotFoundError, OSError, ValueError) as exc:
            raise TrackDownloadError(
                "path is not contained by the configured root"
            ) from exc
        return resolved

    @staticmethod
    def _identity(path: Path) -> tuple[int, int, int]:
        try:
            details = path.lstat()
        except OSError as exc:
            raise TrackDownloadError(
                "replacement target is no longer available"
            ) from exc
        if not stat.S_ISREG(details.st_mode):
            raise TrackDownloadError("replacement target is no longer a regular file")
        return details.st_dev, details.st_ino, details.st_mode

    @staticmethod
    def _backup_original(target: Path, backup: Path) -> None:
        try:
            os.link(target, backup)
        except OSError:
            shutil.copy2(target, backup)

    @staticmethod
    def _restore_original(backup: Path, target: Path) -> None:
        try:
            os.replace(backup, target)
        except OSError:
            logger.exception(
                "Could not restore original track after failed replacement"
            )

    @staticmethod
    def _check_cancelled(cancel_token: CancelToken) -> None:
        if cancel_token.is_cancelled:
            raise CancellationError("Track operation cancelled")

    def _record_failure(self, video_id: str, error: BaseException) -> None:
        try:
            self._catalog.record_failure(video_id, str(error))
        except Exception:
            logger.exception("Could not persist individual-track failure")

    def _restore_downloaded(self, video_id: str) -> None:
        try:
            self._catalog.restore_downloaded(video_id)
        except Exception:
            logger.exception("Could not restore catalog state after cancellation")


def create_track_download_service(
    catalog: CatalogService,
    base_path: Path,
    audio_format: AudioCodec,
    *,
    audio_quality: int = 0,
    cookies_path: Path | None = None,
    fetch_lyrics: bool = True,
    ytmusic_lyrics_fallback: bool = True,
    apply_replaygain: bool = False,
    ascii_filenames: bool = False,
    download_ugc: bool = False,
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
) -> TrackDownloadService:
    """Build production direct-track orchestration from the shared app settings."""
    pipeline = YubalTrackPipeline(
        audio_format=audio_format,
        audio_quality=audio_quality,
        cookies_path=cookies_path,
        fetch_lyrics=fetch_lyrics,
        ytmusic_lyrics_fallback=ytmusic_lyrics_fallback,
        apply_replaygain=apply_replaygain,
        ascii_filenames=ascii_filenames,
        download_ugc=download_ugc,
        ytdlp_sleep_requests_seconds=ytdlp_sleep_requests_seconds,
        ytdlp_sleep_interval_seconds=ytdlp_sleep_interval_seconds,
        ytdlp_max_sleep_interval_seconds=ytdlp_max_sleep_interval_seconds,
        ytdlp_max_retries=ytdlp_max_retries,
        ytdlp_retry_backoff_base_seconds=ytdlp_retry_backoff_base_seconds,
        ytdlp_retry_backoff_max_seconds=ytdlp_retry_backoff_max_seconds,
        ytmusicapi_sleep_min_seconds=ytmusicapi_sleep_min_seconds,
        ytmusicapi_sleep_max_seconds=ytmusicapi_sleep_max_seconds,
        ytmusicapi_request_timeout_seconds=ytmusicapi_request_timeout_seconds,
        ytmusicapi_max_retries=ytmusicapi_max_retries,
        ytmusicapi_retry_backoff_base_seconds=ytmusicapi_retry_backoff_base_seconds,
        ytmusicapi_retry_backoff_max_seconds=ytmusicapi_retry_backoff_max_seconds,
    )
    return TrackDownloadService(
        catalog,
        base_path,
        audio_format,
        pipeline,
    )
