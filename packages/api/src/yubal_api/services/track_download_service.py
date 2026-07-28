"""Safe individual-track download and atomic replacement orchestration."""

import hashlib
import json
import logging
import os
import shutil
import stat
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from dataclasses import replace as dataclass_replace
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Protocol
from uuid import uuid4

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
from yubal_api.domain.enums import JobStatus
from yubal_api.services.catalog_service import (
    AudioProber,
    AudioProperties,
    CatalogService,
    probe_audio,
)
from yubal_api.services.rooted_filesystem import RootedFilesystem

logger = logging.getLogger(__name__)

_WATCH_URL = "https://music.youtube.com/watch?v={video_id}"
_MANIFEST_NAME = "transaction.json"
_MANIFEST_VERSION = 1
_MAX_MANIFEST_BYTES = 64 * 1024
_OS_REPLACE = os.replace
_CODEC_FAMILIES: dict[AudioCodec, frozenset[str]] = {
    AudioCodec.OPUS: frozenset({"opus", "ogg", "oggopus"}),
    AudioCodec.MP3: frozenset({"mp3", "mpeg", "mpeg3"}),
    AudioCodec.M4A: frozenset({"m4a", "mp4", "aac", "alac"}),
}


class TrackDownloadError(RuntimeError):
    """An individual track could not be downloaded or safely replaced."""


class TrackRollbackError(TrackDownloadError):
    """A failed commit could not be rolled back automatically."""

    def __init__(self) -> None:
        super().__init__(
            "replacement rollback failed; private recovery material was retained"
        )


class TrackCatalog(Protocol):
    """Catalog operations required by individual-track execution."""

    def get(self, video_id: str) -> TrackRecord | None: ...

    def probe_existing(self, video_id: str, path: Path) -> TrackRecord: ...

    def record_failure(self, video_id: str, error: str) -> TrackRecord: ...

    def reconcile(self, video_id: str) -> TrackRecord: ...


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


def _no_transaction_action() -> None:
    """Default resolver for downloads that did not replace library files."""


@dataclass(slots=True)
class TrackDownloadOutcome:
    """Verified local result whose filesystem transaction must be resolved once."""

    video_id: str
    output_path: Path
    audio: AudioProperties
    replaced: bool
    _finalize_action: Callable[[], None] = field(
        default=_no_transaction_action,
        repr=False,
    )
    _abort_action: Callable[[], None] = field(
        default=_no_transaction_action,
        repr=False,
    )
    _resolution_lock: threading.Lock = field(
        default_factory=threading.Lock,
        init=False,
        repr=False,
    )
    _resolved: bool = field(default=False, init=False, repr=False)

    def finalize(self) -> None:
        """Discard rollback material after durable COMPLETED wins."""
        self._resolve(self._finalize_action)

    def abort(self) -> None:
        """Undo an uncommitted filesystem install before releasing the worker slot."""
        self._resolve(self._abort_action)

    def _resolve(self, action: Callable[[], None]) -> None:
        with self._resolution_lock:
            if self._resolved:
                return
            self._resolved = True
        action()


@dataclass(frozen=True, slots=True)
class _FileIdentity:
    """Filesystem identity and mutation facts captured at a trust boundary."""

    device: int
    inode: int
    mode: int
    size: int
    modified_ns: int
    changed_ns: int


@dataclass(frozen=True, slots=True)
class _FileSnapshot:
    """Identity plus content captured while a regular file remained stable."""

    identity: _FileIdentity
    digest: bytes


@dataclass(frozen=True, slots=True)
class _TrackTransaction:
    """Self-contained recovery facts for one installed replacement."""

    job_id: str
    video_id: str
    operation: str
    target: str
    audio_backup: str | None
    lyric_backup: str | None
    original_audio: _FileSnapshot | None
    candidate_audio: _FileSnapshot | None
    original_lyric: _FileSnapshot | None
    candidate_lyric: _FileSnapshot | None
    installed_audio: _FileSnapshot | None = None
    installed_lyric: _FileSnapshot | None = None
    phase: str = "prepared"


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
        atomic_replacer: AtomicReplacer | None = None,
    ) -> None:
        self._catalog = catalog
        self._base_path = base_path
        self._audio_format = audio_format
        self._pipeline = pipeline
        self._audio_prober = audio_prober
        self._atomic_replacer = atomic_replacer
        self._files = RootedFilesystem(base_path, TrackDownloadError)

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
        self,
        video_id: str,
        cancel_token: CancelToken,
        *,
        job_id: str | None = None,
    ) -> TrackDownloadOutcome:
        """Download a missing track, or verify and skip its trusted local file."""
        track = self._require_track(video_id)
        try:
            target = self._persisted_target(track)
            existing = (
                self._trusted_existing_target(target) if target is not None else None
            )
            self._check_cancelled(cancel_token)
            if existing is not None:
                audio = self._probe_configured_audio(existing)
                self._catalog.probe_existing(video_id, existing)
                return TrackDownloadOutcome(
                    video_id,
                    existing,
                    audio,
                    replaced=False,
                    _abort_action=lambda: self._reconcile(video_id),
                )
            return self._download_missing(
                video_id,
                cancel_token,
                job_id=job_id or f"unowned-{uuid4().hex}",
            )
        except CancellationError:
            self._reconcile(video_id)
            raise
        except Exception as exc:
            self._record_failure(video_id, exc)
            raise

    def redownload(
        self,
        video_id: str,
        cancel_token: CancelToken,
        *,
        job_id: str | None = None,
    ) -> TrackDownloadOutcome:
        """Replace a trusted original through private same-filesystem staging."""
        track = self._require_track(video_id)
        try:
            target = self._persisted_target(track)
            existing = (
                self._trusted_existing_target(target) if target is not None else None
            )
            if existing is None:
                return self._download_missing(
                    video_id,
                    cancel_token,
                    job_id=job_id or f"unowned-{uuid4().hex}",
                )
            return self._replace_existing(
                video_id,
                existing,
                cancel_token,
                job_id=job_id or f"unowned-{uuid4().hex}",
            )
        except CancellationError:
            self._reconcile(video_id)
            raise
        except Exception as exc:
            self._record_failure(video_id, exc)
            raise

    def recover_transactions(
        self,
        job_states: Mapping[str, tuple[JobStatus, str, bool]],
    ) -> None:
        """Resolve private replacement transactions from durable owning job state."""
        first_failure: Exception | None = None
        known_video_ids = {state[1] for state in job_states.values()}
        for transaction_path in self._transaction_directories():
            if transaction_path.name.startswith(".yubal-resolved-"):
                self._discard_resolved_tombstone(transaction_path)
                continue
            if transaction_path.name.startswith(".yubal-new-"):
                try:
                    self._validate_preinstall_directory(transaction_path)
                    self._discard_transaction(transaction_path)
                except Exception as error:
                    logger.exception(
                        "Unsafe new-track pre-install directory in %s",
                        transaction_path.name,
                    )
                    first_failure = first_failure or error
                continue
            if not (transaction_path / _MANIFEST_NAME).exists():
                try:
                    self._discard_manifestless_preinstall(transaction_path)
                except Exception as error:
                    logger.exception(
                        "Unsafe manifestless individual-track transaction in %s",
                        transaction_path.name,
                    )
                    first_failure = first_failure or error
                continue
            try:
                transaction = self._load_transaction(transaction_path)
            except Exception as error:
                logger.exception(
                    "Invalid individual-track recovery manifest in %s",
                    transaction_path.name,
                )
                first_failure = first_failure or error
                continue

            try:
                durable_state = job_states.get(transaction.job_id)
                if (
                    durable_state is not None
                    and durable_state[1] != transaction.video_id
                ):
                    raise TrackDownloadError(
                        "recovery manifest does not match its durable track job"
                    )
                durable_status = durable_state[0] if durable_state is not None else None
                if durable_status is JobStatus.COMPLETED:
                    self._require_installed_transaction(
                        transaction_path,
                        transaction,
                    )
                else:
                    self._abort_transaction(transaction_path, transaction)
                if (
                    durable_state is None
                    and transaction.video_id not in known_video_ids
                ):
                    self._catalog.reconcile(transaction.video_id)
                self._discard_transaction(transaction_path)
            except Exception as error:
                logger.exception(
                    "Retaining unresolved individual-track recovery for job %s",
                    transaction.job_id,
                )
                try:
                    self._retain_transaction(transaction_path)
                except Exception:
                    logger.exception(
                        "Could not move unresolved transaction into recovery"
                    )
                first_failure = first_failure or error
        if first_failure is not None:
            raise TrackRollbackError() from first_failure

    def _download_missing(
        self,
        video_id: str,
        cancel_token: CancelToken,
        *,
        job_id: str,
    ) -> TrackDownloadOutcome:
        self._check_cancelled(cancel_token)
        self._ensure_library_root()
        staging, staging_descriptor = self._files.create_private_directory(
            self._base_path,
            ".yubal-new-",
        )
        pipeline_staging = self._files.descriptor_directory_path(staging_descriptor)
        transaction: _TrackTransaction | None = None
        transaction_open = False
        retain_recovery = False
        install_authorized = False
        try:
            result = self._pipeline.run(
                _WATCH_URL.format(video_id=video_id),
                pipeline_staging,
                cancel_token,
                strict_postprocessing=False,
            )
            self._check_cancelled(cancel_token)
            reported_output = self._successful_output(result, video_id)
            pinned_staged = self._single_staged_audio(
                pipeline_staging,
                reported_output,
            )
            pinned_staged_lyric = self._trusted_staged_lyric(
                pinned_staged,
                pipeline_staging,
            )
            audio = self._probe_optional_audio(pinned_staged)
            staged_relative = pinned_staged.relative_to(pipeline_staging)
            staging_details = self._files.require_directory(
                staging,
                staging_descriptor,
            )
            staged = staging.joinpath(*staged_relative.parts)
            staged_lyric = (
                staged.with_suffix(".lrc") if pinned_staged_lyric is not None else None
            )
            candidate_audio = self._snapshot(staged)
            candidate_lyric = (
                self._snapshot(staged_lyric) if staged_lyric is not None else None
            )
            self._fsync_file(staged)
            if staged_lyric is not None:
                self._fsync_file(staged_lyric)
            self._check_cancelled(cancel_token)

            relative = self._validated_relative_path(staged_relative.as_posix())
            target = self._ensure_library_target(relative)
            target_lyric = target.with_suffix(".lrc")
            if self._optional_recovery_snapshot(target) is not None:
                raise TrackDownloadError(
                    "new-track target appeared while download was staging"
                )
            if (
                staged_lyric is not None
                and self._optional_recovery_snapshot(target_lyric) is not None
            ):
                raise TrackDownloadError(
                    "new-track lyric target appeared while download was staging"
                )

            transaction = _TrackTransaction(
                job_id=job_id,
                video_id=video_id,
                operation="create",
                target=relative.as_posix(),
                audio_backup=None,
                lyric_backup=None,
                original_audio=None,
                candidate_audio=candidate_audio,
                original_lyric=None,
                candidate_lyric=candidate_lyric,
                phase="prepared",
            )
            self._write_transaction(staging, transaction)
            transaction_path = self._base_path / f".yubal-replace-{uuid4().hex}"
            self._files.rename(
                staging,
                transaction_path,
                source_validator=lambda details: (
                    details.st_dev == staging_details.st_dev
                    and details.st_ino == staging_details.st_ino
                ),
            )
            staging = transaction_path
            self._files.require_directory(staging, staging_descriptor)
            install_authorized = True
            staged = staging.joinpath(*staged_relative.parts)
            staged_lyric = (
                staged.with_suffix(".lrc") if candidate_lyric is not None else None
            )

            if self._optional_recovery_snapshot(target) is not None:
                raise TrackDownloadError(
                    "new-track target changed before atomic install"
                )
            if (
                staged_lyric is not None
                and self._optional_recovery_snapshot(target_lyric) is not None
            ):
                raise TrackDownloadError(
                    "new-track lyric target changed before atomic install"
                )
            self._files.link(
                staged,
                target,
                source_validator=lambda details: (
                    self._identity_from_stat(details) == candidate_audio.identity
                ),
            )
            if staged_lyric is not None:
                assert candidate_lyric is not None
                self._files.link(
                    staged_lyric,
                    target_lyric,
                    source_validator=lambda details: (
                        self._identity_from_stat(details) == candidate_lyric.identity
                    ),
                )

            installed_audio = self._snapshot(target)
            if not self._matches_candidate(installed_audio, candidate_audio):
                raise TrackDownloadError(
                    "installed new track does not match its staged audio"
                )
            installed_lyric = (
                self._optional_recovery_snapshot(target_lyric)
                if candidate_lyric is not None
                else None
            )
            if candidate_lyric is not None and (
                installed_lyric is None
                or not self._matches_candidate(installed_lyric, candidate_lyric)
            ):
                raise TrackDownloadError(
                    "installed new track does not match its staged lyrics"
                )
            transaction = dataclass_replace(
                transaction,
                installed_audio=installed_audio,
                installed_lyric=installed_lyric,
                phase="installed",
            )
            self._write_transaction(staging, transaction)
            self._check_cancelled(cancel_token)
            self._catalog.probe_existing(video_id, target)
            self._check_cancelled(cancel_token)

            def finalize_install() -> None:
                try:
                    self._require_installed_transaction(staging, transaction)
                except BaseException as resolution_error:
                    try:
                        self._retain_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not retain unresolved completed new track"
                        )
                    raise TrackRollbackError() from resolution_error
                self._discard_transaction(staging)

            def abort_install() -> None:
                try:
                    self._abort_transaction(staging, transaction)
                except BaseException as rollback_error:
                    try:
                        self._retain_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not retain unresolved new-track rollback"
                        )
                    raise TrackRollbackError() from rollback_error
                finally:
                    self._reconcile(video_id)
                self._discard_transaction(staging)

            transaction_open = True
            return TrackDownloadOutcome(
                video_id,
                target,
                audio,
                replaced=False,
                _finalize_action=finalize_install,
                _abort_action=abort_install,
            )
        except BaseException:
            if install_authorized and transaction is not None:
                try:
                    self._abort_transaction(staging, transaction)
                except BaseException as rollback_error:
                    retain_recovery = True
                    try:
                        self._retain_transaction(staging)
                    except Exception:
                        logger.exception("Could not retain failed new-track rollback")
                    raise TrackRollbackError() from rollback_error
            raise
        finally:
            try:
                if not retain_recovery and not transaction_open:
                    try:
                        self._discard_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not tombstone private new-track staging"
                        )
            finally:
                os.close(staging_descriptor)

    def _replace_existing(
        self,
        video_id: str,
        target: Path,
        cancel_token: CancelToken,
        *,
        job_id: str,
    ) -> TrackDownloadOutcome:
        self._check_cancelled(cancel_token)
        original = self._snapshot(target)
        staging, staging_descriptor = self._files.create_private_directory(
            self._base_path,
            ".yubal-replace-",
        )
        retain_recovery = False
        manifest_written = False
        target_lyric = target.with_suffix(".lrc")
        transaction_open = False
        transaction: _TrackTransaction | None = None
        try:
            pipeline_staging = self._files.descriptor_directory_path(staging_descriptor)
            transaction = _TrackTransaction(
                job_id=job_id,
                video_id=video_id,
                operation="replace",
                target=self._library_relative(target),
                audio_backup=None,
                lyric_backup=None,
                original_audio=original,
                candidate_audio=None,
                original_lyric=None,
                candidate_lyric=None,
                phase="staging",
            )
            self._write_transaction(staging, transaction)
            manifest_written = True
            result = self._pipeline.run(
                _WATCH_URL.format(video_id=video_id),
                pipeline_staging,
                cancel_token,
                strict_postprocessing=True,
            )
            self._check_cancelled(cancel_token)
            reported_output = self._successful_output(result, video_id)
            pinned_staged = self._single_staged_audio(
                pipeline_staging,
                reported_output,
            )
            pinned_staged_lyric = self._trusted_staged_lyric(
                pinned_staged,
                pipeline_staging,
            )
            self._check_cancelled(cancel_token)
            audio = self._probe_configured_audio(pinned_staged)
            staged_relative = pinned_staged.relative_to(pipeline_staging)
            self._files.require_directory(staging, staging_descriptor)
            staged = staging.joinpath(*staged_relative.parts)
            staged_lyric = (
                staged.with_suffix(".lrc") if pinned_staged_lyric is not None else None
            )
            candidate_audio = self._snapshot(staged)
            candidate_lyric = (
                self._snapshot(staged_lyric) if staged_lyric is not None else None
            )
            self._fsync_file(staged)
            if staged_lyric is not None:
                self._fsync_file(staged_lyric)
            self._check_cancelled(cancel_token)
            self._require_snapshot(
                target,
                original,
                "replacement target changed while staging audio",
            )

            backup = staging / f".original-backup.{self._audio_format.value}"
            self._backup_original(target, backup)
            if self._snapshot(backup).digest != original.digest:
                raise TrackDownloadError(
                    "replacement backup does not match the captured original"
                )

            original_lyric: _FileSnapshot | None = None
            lyric_backup: Path | None = None
            if staged_lyric is not None:
                original_lyric = self._optional_sidecar_snapshot(target_lyric)
                if original_lyric is not None:
                    lyric_backup = staging / ".original-lyrics-backup.lrc"
                    self._backup_original(target_lyric, lyric_backup)
                    if self._snapshot(lyric_backup).digest != original_lyric.digest:
                        raise TrackDownloadError(
                            "replacement lyric backup does not match the original"
                        )

            self._check_cancelled(cancel_token)
            self._require_snapshot(
                target,
                original,
                "replacement target changed after backup",
            )
            if staged_lyric is not None:
                self._require_optional_sidecar_snapshot(
                    target_lyric,
                    original_lyric,
                )

            transaction = dataclass_replace(
                transaction,
                audio_backup=backup.name,
                lyric_backup=lyric_backup.name if lyric_backup is not None else None,
                candidate_audio=candidate_audio,
                original_lyric=original_lyric,
                candidate_lyric=candidate_lyric,
                phase="prepared",
            )
            self._write_transaction(staging, transaction)

            self._files.replace(
                staged,
                target,
                replacer=self._atomic_replacer,
                source_validator=lambda details: (
                    self._identity_from_stat(details) == candidate_audio.identity
                ),
                destination_validator=lambda details: (
                    details is not None
                    and self._identity_from_stat(details) == original.identity
                ),
            )
            if staged_lyric is not None:
                assert candidate_lyric is not None
                self._files.replace(
                    staged_lyric,
                    target_lyric,
                    source_validator=lambda details: (
                        self._identity_from_stat(details) == candidate_lyric.identity
                    ),
                    destination_validator=lambda details: (
                        details is None
                        if original_lyric is None
                        else (
                            details is not None
                            and self._identity_from_stat(details)
                            == original_lyric.identity
                        )
                    ),
                )

            installed_audio = self._snapshot(target)
            if not self._matches_candidate(installed_audio, candidate_audio):
                raise TrackDownloadError(
                    "installed replacement does not match the staged audio"
                )
            installed_lyric = (
                self._optional_sidecar_snapshot(target_lyric)
                if candidate_lyric is not None
                else None
            )
            if candidate_lyric is not None and (
                installed_lyric is None
                or not self._matches_candidate(installed_lyric, candidate_lyric)
            ):
                raise TrackDownloadError(
                    "installed replacement does not match the staged lyrics"
                )
            transaction = dataclass_replace(
                transaction,
                installed_audio=installed_audio,
                installed_lyric=installed_lyric,
                phase="installed",
            )
            self._write_transaction(staging, transaction)
            self._check_cancelled(cancel_token)
            self._catalog.probe_existing(video_id, target)
            self._check_cancelled(cancel_token)

            def finalize_install() -> None:
                try:
                    self._require_installed_transaction(staging, transaction)
                except BaseException as resolution_error:
                    try:
                        self._retain_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not retain unresolved completed replacement"
                        )
                    raise TrackRollbackError() from resolution_error
                self._discard_transaction(staging)

            def abort_install() -> None:
                try:
                    self._abort_transaction(staging, transaction)
                except BaseException as rollback_error:
                    try:
                        self._retain_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not move retained rollback material into recovery"
                        )
                    raise TrackRollbackError() from rollback_error
                finally:
                    self._reconcile(video_id)
                self._discard_transaction(staging)

            transaction_open = True
            return TrackDownloadOutcome(
                video_id,
                target,
                audio,
                replaced=True,
                _finalize_action=finalize_install,
                _abort_action=abort_install,
            )
        except BaseException:
            if (
                transaction is not None
                and manifest_written
                and transaction.phase in {"prepared", "installed"}
            ):
                try:
                    self._abort_transaction(staging, transaction)
                except BaseException as rollback_error:
                    retain_recovery = True
                    try:
                        self._retain_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not move retained rollback material into recovery"
                        )
                    raise TrackRollbackError() from rollback_error
            raise
        finally:
            try:
                if not retain_recovery and not transaction_open:
                    try:
                        self._discard_transaction(staging)
                    except Exception:
                        logger.exception(
                            "Could not tombstone private pre-install staging"
                        )
            finally:
                os.close(staging_descriptor)

    def _require_track(self, video_id: str) -> TrackRecord:
        track = self._catalog.get(video_id)
        if track is None:
            raise KeyError(f"unknown catalog track: {video_id}")
        return track

    def _persisted_target(self, track: TrackRecord) -> Path | None:
        raw = track.output_path
        if raw is None:
            return None
        relative = self._validated_relative_path(raw)
        return self._base_path.joinpath(*relative.parts)

    def _trusted_existing_target(self, target: Path | None) -> Path | None:
        if target is None:
            return None
        self._reject_symlink_components(target)
        if not target.exists():
            return None
        details = self._files.stat(target)
        if details is None:
            return None
        if not stat.S_ISREG(details.st_mode):
            raise TrackDownloadError("replacement target must be a regular file")
        return self._contained_resolved(target, self._base_path)

    def _trusted_pipeline_output(self, output: Path, root: Path) -> Path:
        if output.is_symlink():
            raise TrackDownloadError("pipeline output must not be a symlink")
        self._reject_symlink_components(
            output,
            root=root,
            allow_root_symlink=True,
        )
        if not output.is_file():
            raise TrackDownloadError("pipeline output must be a regular file")
        resolved = self._contained_resolved(output, root)
        expected_suffix = f".{self._audio_format.value}"
        if resolved.suffix.casefold() != expected_suffix:
            raise TrackDownloadError(
                "pipeline output suffix does not match configured codec"
            )
        return output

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
        if trusted.resolve(strict=True) != reported:
            raise TrackDownloadError("reported staged output does not match audio file")
        return trusted

    @staticmethod
    def _successful_output(result: DownloadResult, expected_video_id: str) -> Path:
        accepted_skip = (
            result.status is DownloadStatus.SKIPPED
            and result.skip_reason is SkipReason.FILE_EXISTS
        )
        if (
            result.status is not DownloadStatus.SUCCESS and not accepted_skip
        ) or result.output_path is None:
            raise TrackDownloadError(result.error or "single-track pipeline failed")
        extracted_ids = {
            candidate
            for candidate in (
                result.track.source_video_id,
                result.track.omv_video_id,
                result.track.atv_video_id,
            )
            if candidate
        }
        if (
            expected_video_id not in extracted_ids
            or result.video_id_used != expected_video_id
        ):
            raise TrackDownloadError(
                "single-track pipeline returned an unrelated source identity"
            )
        return result.output_path

    def _probe_optional_audio(self, path: Path) -> AudioProperties:
        try:
            return self._probe_configured_audio(path)
        except Exception:
            return AudioProperties(None, None, None, None)

    def _probe_configured_audio(self, path: Path) -> AudioProperties:
        audio = self._audio_prober(path)
        codec = (audio.codec or "").casefold().replace("-", "").replace("_", "")
        if codec not in _CODEC_FAMILIES[self._audio_format]:
            raise TrackDownloadError(
                "measured audio codec does not match configured codec"
            )
        return audio

    def _reject_symlink_components(
        self,
        path: Path,
        *,
        root: Path | None = None,
        allow_root_symlink: bool = False,
    ) -> None:
        root = root or self._base_path
        try:
            relative = path.relative_to(root)
        except ValueError as exc:
            raise TrackDownloadError(
                "path is not contained by the configured root"
            ) from exc
        current = root
        if current.is_symlink() and not allow_root_symlink:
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

    def _identity(self, path: Path) -> _FileIdentity:
        details = self._files.stat(path)
        if details is None:
            raise TrackDownloadError("replacement target is no longer available")
        if not stat.S_ISREG(details.st_mode):
            raise TrackDownloadError("replacement target is no longer a regular file")
        return self._identity_from_stat(details)

    @staticmethod
    def _identity_from_stat(details: os.stat_result) -> _FileIdentity:
        return _FileIdentity(
            device=details.st_dev,
            inode=details.st_ino,
            mode=details.st_mode,
            size=details.st_size,
            modified_ns=details.st_mtime_ns,
            changed_ns=details.st_ctime_ns,
        )

    def _snapshot(self, path: Path) -> _FileSnapshot:
        before = self._identity(path)
        digest = hashlib.sha256()
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        try:
            descriptor = self._files.open_file(path, flags)
            with os.fdopen(descriptor, "rb") as source:
                opened = self._identity_from_stat(os.fstat(source.fileno()))
                if opened != before:
                    raise TrackDownloadError(
                        "replacement file changed while being inspected"
                    )
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    digest.update(chunk)
                after_open = self._identity_from_stat(os.fstat(source.fileno()))
        except OSError as exc:
            raise TrackDownloadError(
                "replacement file could not be read safely"
            ) from exc
        after = self._identity(path)
        if before != after_open or after_open != after:
            raise TrackDownloadError("replacement file changed while being inspected")
        return _FileSnapshot(identity=after, digest=digest.digest())

    def _require_snapshot(
        self,
        path: Path,
        expected: _FileSnapshot,
        message: str,
    ) -> None:
        if self._snapshot(path) != expected:
            raise TrackDownloadError(message)

    def _trusted_staged_lyric(self, staged: Path, staging: Path) -> Path | None:
        lyric = staged.with_suffix(".lrc")
        if not lyric.exists() and not lyric.is_symlink():
            return None
        if lyric.is_symlink():
            raise TrackDownloadError("staged lyric must not be a symlink")
        self._reject_symlink_components(
            lyric,
            root=staging,
            allow_root_symlink=True,
        )
        if not lyric.is_file():
            raise TrackDownloadError("staged lyric must be a regular file")
        self._contained_resolved(lyric, staging)
        return lyric

    def _optional_sidecar_snapshot(self, path: Path) -> _FileSnapshot | None:
        self._reject_symlink_components(path)
        details = self._files.stat(path)
        if details is None:
            return None
        if not stat.S_ISREG(details.st_mode):
            raise TrackDownloadError("existing lyric must be a regular file")
        return self._snapshot(path)

    def _require_optional_sidecar_snapshot(
        self,
        path: Path,
        expected: _FileSnapshot | None,
    ) -> None:
        actual = self._optional_sidecar_snapshot(path)
        if actual != expected:
            raise TrackDownloadError("replacement lyric target changed before commit")

    def _backup_original(self, target: Path, backup: Path) -> None:
        source_descriptor: int | None = None
        backup_descriptor: int | None = None
        try:
            source_descriptor = self._files.open_file(
                target,
                os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
            )
            backup_descriptor = self._files.open_file(
                backup,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
            with (
                os.fdopen(source_descriptor, "rb") as source,
                os.fdopen(backup_descriptor, "wb") as destination,
            ):
                source_descriptor = None
                backup_descriptor = None
                shutil.copyfileobj(source, destination)
                destination.flush()
                os.fchmod(destination.fileno(), 0o600)
                os.fsync(destination.fileno())
            self._files.fsync_directory(backup.parent)
        finally:
            if source_descriptor is not None:
                os.close(source_descriptor)
            if backup_descriptor is not None:
                os.close(backup_descriptor)

    def _abort_transaction(
        self,
        transaction_path: Path,
        transaction: _TrackTransaction,
    ) -> None:
        """Restore only files still owned by this replacement transaction."""
        if transaction.phase == "staging":
            return
        candidate_audio = transaction.candidate_audio
        if candidate_audio is None:
            raise TrackDownloadError("recovery audio metadata is incomplete")
        if transaction.operation == "replace" and (
            transaction.original_audio is None or transaction.audio_backup is None
        ):
            raise TrackDownloadError("replacement recovery metadata is incomplete")
        target = self._transaction_target(transaction_path, transaction)
        target_lyric = target.with_suffix(".lrc")
        audio_state = self._transaction_file_state(
            target,
            original=transaction.original_audio,
            candidate=candidate_audio,
            installed=transaction.installed_audio,
        )
        lyric_state = "untouched"
        if transaction.candidate_lyric is not None:
            lyric_state = self._transaction_file_state(
                target_lyric,
                original=transaction.original_lyric,
                candidate=transaction.candidate_lyric,
                installed=transaction.installed_lyric,
            )

        if audio_state == "changed" or lyric_state == "changed":
            raise TrackDownloadError(
                "installed output changed after replacement; rollback was refused"
            )

        audio_backup: Path | None = None
        if audio_state == "installed" and transaction.original_audio is not None:
            if transaction.audio_backup is None:
                raise TrackDownloadError("original audio backup is unavailable")
            audio_backup = self._transaction_backup(
                transaction_path,
                transaction.audio_backup,
                transaction.original_audio,
            )
        lyric_backup: Path | None = None
        if (
            lyric_state == "installed"
            and transaction.original_lyric is not None
            and transaction.lyric_backup is not None
        ):
            lyric_backup = self._transaction_backup(
                transaction_path,
                transaction.lyric_backup,
                transaction.original_lyric,
            )

        # Re-check the coordinated pair after validating every required backup,
        # before making the first restoration write.
        if (
            self._transaction_file_state(
                target,
                original=transaction.original_audio,
                candidate=candidate_audio,
                installed=transaction.installed_audio,
            )
            != audio_state
        ):
            raise TrackDownloadError("installed audio changed during rollback")
        if transaction.candidate_lyric is not None and (
            self._transaction_file_state(
                target_lyric,
                original=transaction.original_lyric,
                candidate=transaction.candidate_lyric,
                installed=transaction.installed_lyric,
            )
            != lyric_state
        ):
            raise TrackDownloadError("installed lyrics changed during rollback")

        if audio_state == "installed":
            if transaction.original_audio is None:
                self._unlink_owned_install(
                    target,
                    candidate_audio,
                    transaction.installed_audio,
                )
            else:
                if audio_backup is None:
                    raise TrackDownloadError("original audio backup is unavailable")
                self._restore_backup(
                    audio_backup,
                    target,
                    transaction.original_audio,
                    transaction_path,
                    candidate=candidate_audio,
                    installed=transaction.installed_audio,
                )

        if lyric_state == "installed":
            if transaction.original_lyric is not None:
                if lyric_backup is None:
                    raise TrackDownloadError("original lyric backup is unavailable")
                assert transaction.candidate_lyric is not None
                self._restore_backup(
                    lyric_backup,
                    target_lyric,
                    transaction.original_lyric,
                    transaction_path,
                    candidate=transaction.candidate_lyric,
                    installed=transaction.installed_lyric,
                )
            else:
                assert transaction.candidate_lyric is not None
                self._unlink_owned_install(
                    target_lyric,
                    transaction.candidate_lyric,
                    transaction.installed_lyric,
                )

        if transaction.original_audio is None:
            if self._optional_recovery_snapshot(target) is not None:
                raise TrackDownloadError("created audio was not removed")
        else:
            self._require_restored_file(target, transaction.original_audio)
        if transaction.candidate_lyric is not None:
            if transaction.original_lyric is None:
                if self._optional_recovery_snapshot(target_lyric) is not None:
                    raise TrackDownloadError("replacement lyric was not removed")
            else:
                self._require_restored_file(
                    target_lyric,
                    transaction.original_lyric,
                )

    def _require_installed_transaction(
        self,
        transaction_path: Path,
        transaction: _TrackTransaction,
    ) -> None:
        """Verify the committed pair before deleting its sole rollback copy."""
        candidate_audio = transaction.candidate_audio
        if candidate_audio is None:
            raise TrackDownloadError("completed transaction was never prepared")
        target = self._transaction_target(transaction_path, transaction)
        actual_audio = self._optional_recovery_snapshot(target)
        if not self._matches_recorded_install(
            actual_audio,
            candidate_audio,
            transaction.installed_audio,
        ):
            raise TrackDownloadError(
                "completed replacement audio no longer matches its transaction"
            )

        if transaction.candidate_lyric is not None:
            actual_lyric = self._optional_recovery_snapshot(target.with_suffix(".lrc"))
            if not self._matches_recorded_install(
                actual_lyric,
                transaction.candidate_lyric,
                transaction.installed_lyric,
            ):
                raise TrackDownloadError(
                    "completed replacement lyrics no longer match its transaction"
                )

    def _transaction_file_state(
        self,
        path: Path,
        *,
        original: _FileSnapshot | None,
        candidate: _FileSnapshot,
        installed: _FileSnapshot | None,
    ) -> str:
        actual = self._optional_recovery_snapshot(path)
        if self._matches_original_state(actual, original):
            return "original"
        if self._matches_recorded_install(actual, candidate, installed):
            return "installed"
        return "changed"

    @staticmethod
    def _matches_original_state(
        actual: _FileSnapshot | None,
        original: _FileSnapshot | None,
    ) -> bool:
        if original is None:
            return actual is None
        if actual is None:
            return False
        return (
            actual.digest == original.digest
            and actual.identity.size == original.identity.size
            and stat.S_IMODE(actual.identity.mode)
            == stat.S_IMODE(original.identity.mode)
        )

    @classmethod
    def _matches_recorded_install(
        cls,
        actual: _FileSnapshot | None,
        candidate: _FileSnapshot,
        installed: _FileSnapshot | None,
    ) -> bool:
        if actual is None:
            return False
        if installed is not None:
            return actual == installed
        return cls._matches_candidate(actual, candidate)

    @staticmethod
    def _matches_candidate(
        actual: _FileSnapshot,
        candidate: _FileSnapshot,
    ) -> bool:
        """Match a staged inode after rename, whose ctime necessarily changes."""
        actual_identity = actual.identity
        candidate_identity = candidate.identity
        return (
            actual.digest == candidate.digest
            and actual_identity.device == candidate_identity.device
            and actual_identity.inode == candidate_identity.inode
            and actual_identity.mode == candidate_identity.mode
            and actual_identity.size == candidate_identity.size
            and actual_identity.modified_ns == candidate_identity.modified_ns
        )

    def _unlink_owned_install(
        self,
        path: Path,
        candidate: _FileSnapshot,
        installed: _FileSnapshot | None,
    ) -> None:
        """Unlink through an anchored parent only while the recorded inode remains."""
        actual = self._optional_recovery_snapshot(path)
        if not self._matches_recorded_install(actual, candidate, installed):
            raise TrackDownloadError("installed output changed before removal")
        assert actual is not None
        directory, name = self._files.open_parent(path)
        try:
            details = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if self._identity_from_stat(details) != actual.identity:
                raise TrackDownloadError("installed output changed during removal")
            # An uncooperative writer can still race this final anchored stat and
            # unlink; portable Python exposes no filesystem compare-and-unlink CAS.
            os.unlink(name, dir_fd=directory)
            os.fsync(directory)
        finally:
            os.close(directory)

    def _transaction_target(
        self,
        transaction_path: Path,
        transaction: _TrackTransaction,
    ) -> Path:
        self._validate_transaction_directory(transaction_path)
        target = self._library_target(transaction.target)
        return target

    def _transaction_backup(
        self,
        transaction_path: Path,
        name: str,
        expected: _FileSnapshot,
    ) -> Path:
        backup = transaction_path / name
        self._reject_symlink_components(backup, root=transaction_path)
        actual = self._snapshot(backup)
        if (
            actual.digest != expected.digest
            or actual.identity.size != expected.identity.size
        ):
            raise TrackDownloadError("recovery backup does not match its original")
        if stat.S_IMODE(actual.identity.mode) != 0o600:
            raise TrackDownloadError("recovery backup permissions are not private")
        return backup

    def _optional_recovery_snapshot(self, path: Path) -> _FileSnapshot | None:
        details = self._files.stat(path)
        if details is None:
            return None
        if not stat.S_ISREG(details.st_mode):
            raise TrackDownloadError("recovery target is not a regular file")
        return self._snapshot(path)

    def _restore_backup(
        self,
        backup: Path,
        target: Path,
        expected: _FileSnapshot,
        transaction_path: Path,
        *,
        candidate: _FileSnapshot,
        installed: _FileSnapshot | None,
    ) -> None:
        temporary = transaction_path / f".restore-{uuid4().hex}.tmp"
        source_descriptor: int | None = None
        destination_descriptor: int | None = None
        try:
            source_descriptor = self._files.open_file(
                backup,
                os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
            )
            destination_descriptor = self._files.open_file(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
            with (
                os.fdopen(source_descriptor, "rb") as source,
                os.fdopen(destination_descriptor, "wb") as destination,
            ):
                source_descriptor = None
                destination_descriptor = None
                shutil.copyfileobj(source, destination)
                destination.flush()
                os.fchmod(
                    destination.fileno(),
                    stat.S_IMODE(expected.identity.mode),
                )
                os.fsync(destination.fileno())
            self._replace_owned_install(
                temporary,
                target,
                candidate,
                installed,
            )
        finally:
            if source_descriptor is not None:
                os.close(source_descriptor)
            if destination_descriptor is not None:
                os.close(destination_descriptor)
            self._files.unlink(temporary)

    def _replace_owned_install(
        self,
        replacement: Path,
        target: Path,
        candidate: _FileSnapshot,
        installed: _FileSnapshot | None,
    ) -> None:
        """Anchor both rename operands and recheck the destination immediately."""
        actual = self._optional_recovery_snapshot(target)
        if not self._matches_recorded_install(actual, candidate, installed):
            raise TrackDownloadError("installed output changed before restoration")
        assert actual is not None
        source_directory, source_name = self._files.open_parent(replacement)
        try:
            target_directory, target_name = self._files.open_parent(target)
            try:
                details = os.stat(
                    target_name,
                    dir_fd=target_directory,
                    follow_symlinks=False,
                )
                if self._identity_from_stat(details) != actual.identity:
                    raise TrackDownloadError(
                        "installed output changed during restoration"
                    )
                # The parent/name anchoring closes path-redirection races. A writer
                # that does not cooperate with our transaction can still replace the
                # same name between this final stat and rename: POSIX has no portable
                # compare-and-swap rename exposed by Python.
                os.replace(
                    source_name,
                    target_name,
                    src_dir_fd=source_directory,
                    dst_dir_fd=target_directory,
                )
                os.fsync(source_directory)
                os.fsync(target_directory)
            finally:
                os.close(target_directory)
        finally:
            os.close(source_directory)

    def _require_restored_file(
        self,
        path: Path,
        original: _FileSnapshot,
    ) -> None:
        restored = self._snapshot(path)
        if (
            restored.digest != original.digest
            or restored.identity.size != original.identity.size
            or stat.S_IMODE(restored.identity.mode)
            != stat.S_IMODE(original.identity.mode)
        ):
            raise TrackDownloadError("restored file does not match its original")

    def _retain_recovery(self, staging: Path) -> Path:
        recovery = staging.parent / f".yubal-recovery-{uuid4().hex}"
        self._files.rename(staging, recovery)
        directory = self._files.open_directory(recovery)
        try:
            os.fchmod(directory, 0o700)
            os.fsync(directory)
        finally:
            os.close(directory)
        return recovery

    def _retain_transaction(self, transaction_path: Path) -> Path:
        if transaction_path.name.startswith(".yubal-recovery-"):
            return transaction_path
        return self._retain_recovery(transaction_path)

    def _discard_transaction(self, transaction_path: Path) -> None:
        """Atomically mark a resolved transaction before recursive deletion."""
        details = self._files.stat(transaction_path)
        if details is None:
            return
        if not stat.S_ISDIR(details.st_mode):
            raise TrackDownloadError("transaction cleanup path is not a directory")
        tombstone = transaction_path.parent / f".yubal-resolved-{uuid4().hex}"
        self._files.rename(transaction_path, tombstone)
        self._discard_resolved_tombstone(tombstone)

    def _discard_resolved_tombstone(self, tombstone: Path) -> None:
        """Best-effort cleanup that is safe to repeat after process death."""
        details = self._files.stat(tombstone)
        if details is None:
            return
        if not stat.S_ISDIR(details.st_mode):
            raise TrackDownloadError("resolved transaction path is not a directory")
        try:
            self._files.remove_tree(tombstone)
        except TrackDownloadError:
            logger.warning(
                "Resolved transaction cleanup remains pending: %s",
                tombstone.name,
                exc_info=True,
            )

    def _discard_manifestless_preinstall(self, transaction_path: Path) -> None:
        """Clean only the empty/temp-only window before the first durable manifest."""
        if not transaction_path.name.startswith(".yubal-replace-"):
            raise TrackDownloadError("manifestless recovery directory is unsafe")
        self._validate_transaction_directory(transaction_path)
        temporary_prefix = f".{_MANIFEST_NAME}."
        for child in transaction_path.iterdir():
            if (
                child.is_symlink()
                or not child.is_file()
                or not child.name.startswith(temporary_prefix)
                or not child.name.endswith(".tmp")
            ):
                raise TrackDownloadError(
                    "manifestless recovery directory contains staged data"
                )
        self._discard_transaction(transaction_path)

    def _validate_preinstall_directory(self, path: Path) -> None:
        if not path.name.startswith(".yubal-new-"):
            raise TrackDownloadError("new-track staging name is invalid")
        directory = self._files.open_directory(path)
        os.close(directory)

    def _write_transaction(
        self,
        transaction_path: Path,
        transaction: _TrackTransaction,
    ) -> None:
        payload = {
            "version": _MANIFEST_VERSION,
            "job_id": transaction.job_id,
            "video_id": transaction.video_id,
            "operation": transaction.operation,
            "target": transaction.target,
            "audio_backup": transaction.audio_backup,
            "lyric_backup": transaction.lyric_backup,
            "original_audio": self._optional_snapshot_payload(
                transaction.original_audio
            ),
            "candidate_audio": self._optional_snapshot_payload(
                transaction.candidate_audio
            ),
            "original_lyric": self._optional_snapshot_payload(
                transaction.original_lyric
            ),
            "candidate_lyric": self._optional_snapshot_payload(
                transaction.candidate_lyric
            ),
            "installed_audio": self._optional_snapshot_payload(
                transaction.installed_audio
            ),
            "installed_lyric": self._optional_snapshot_payload(
                transaction.installed_lyric
            ),
            "phase": transaction.phase,
        }
        encoded = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        temporary = f".{_MANIFEST_NAME}.{uuid4().hex}.tmp"
        directory = self._files.open_directory(transaction_path)
        descriptor: int | None = None
        try:
            descriptor = os.open(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
                dir_fd=directory,
            )
            with os.fdopen(descriptor, "wb") as destination:
                descriptor = None
                os.fchmod(destination.fileno(), 0o600)
                destination.write(encoded)
                destination.flush()
                os.fsync(destination.fileno())
            _OS_REPLACE(
                temporary,
                _MANIFEST_NAME,
                src_dir_fd=directory,
                dst_dir_fd=directory,
            )
            os.fsync(directory)
        finally:
            if descriptor is not None:
                os.close(descriptor)
            try:
                os.unlink(temporary, dir_fd=directory)
            except FileNotFoundError:
                pass
            os.close(directory)

    def _load_transaction(self, transaction_path: Path) -> _TrackTransaction:
        self._validate_transaction_directory(transaction_path)
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        directory = self._files.open_directory(transaction_path)
        try:
            descriptor = os.open(_MANIFEST_NAME, flags, dir_fd=directory)
            with os.fdopen(descriptor, "rb") as source:
                details = os.fstat(source.fileno())
                if (
                    not stat.S_ISREG(details.st_mode)
                    or details.st_size > _MAX_MANIFEST_BYTES
                ):
                    raise TrackDownloadError("recovery manifest is invalid")
                encoded = source.read(_MAX_MANIFEST_BYTES + 1)
        except (OSError, ValueError) as exc:
            raise TrackDownloadError("recovery manifest could not be read") from exc
        finally:
            os.close(directory)
        if len(encoded) > _MAX_MANIFEST_BYTES:
            raise TrackDownloadError("recovery manifest is too large")
        try:
            payload = json.loads(encoded)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise TrackDownloadError("recovery manifest is not valid JSON") from exc
        if not isinstance(payload, dict) or set(payload) != {
            "version",
            "job_id",
            "video_id",
            "operation",
            "target",
            "audio_backup",
            "lyric_backup",
            "original_audio",
            "candidate_audio",
            "original_lyric",
            "candidate_lyric",
            "installed_audio",
            "installed_lyric",
            "phase",
        }:
            raise TrackDownloadError("recovery manifest fields are invalid")
        if payload["version"] != _MANIFEST_VERSION:
            raise TrackDownloadError("recovery manifest version is unsupported")

        job_id = self._manifest_string(payload, "job_id")
        video_id = self._manifest_string(payload, "video_id")
        operation = self._manifest_string(payload, "operation")
        if operation not in {"create", "replace"}:
            raise TrackDownloadError("recovery operation is invalid")
        target = self._manifest_string(payload, "target")
        self._library_target(target)
        expected_audio_backup = f".original-backup.{self._audio_format.value}"
        audio_backup_value = payload["audio_backup"]
        if (
            audio_backup_value is not None
            and audio_backup_value != expected_audio_backup
        ):
            raise TrackDownloadError("recovery audio backup name is invalid")

        lyric_backup_value = payload["lyric_backup"]
        if lyric_backup_value is not None and lyric_backup_value != (
            ".original-lyrics-backup.lrc"
        ):
            raise TrackDownloadError("recovery lyric backup name is invalid")

        original_audio = self._optional_snapshot_from_payload(payload["original_audio"])
        candidate_audio = self._optional_snapshot_from_payload(
            payload["candidate_audio"]
        )
        original_lyric = self._optional_snapshot_from_payload(payload["original_lyric"])
        candidate_lyric = self._optional_snapshot_from_payload(
            payload["candidate_lyric"]
        )
        installed_audio = self._optional_snapshot_from_payload(
            payload["installed_audio"]
        )
        installed_lyric = self._optional_snapshot_from_payload(
            payload["installed_lyric"]
        )
        phase = payload["phase"]
        if phase not in {"staging", "prepared", "installed"}:
            raise TrackDownloadError("recovery phase is invalid")
        if operation == "replace" and original_audio is None:
            raise TrackDownloadError("replacement original facts are missing")
        if operation == "create" and (
            original_audio is not None
            or audio_backup_value is not None
            or original_lyric is not None
            or lyric_backup_value is not None
        ):
            raise TrackDownloadError("created-file recovery facts are inconsistent")
        if (lyric_backup_value is not None) != (original_lyric is not None):
            raise TrackDownloadError("recovery lyric backup facts are inconsistent")
        if candidate_lyric is None and (
            original_lyric is not None or installed_lyric is not None
        ):
            raise TrackDownloadError("recovery lyric facts are inconsistent")
        if phase == "staging" and (
            operation != "replace"
            or audio_backup_value is not None
            or lyric_backup_value is not None
            or candidate_audio is not None
            or original_lyric is not None
            or candidate_lyric is not None
            or installed_audio is not None
            or installed_lyric is not None
        ):
            raise TrackDownloadError("staging recovery facts are inconsistent")
        if phase == "prepared" and (
            candidate_audio is None
            or (operation == "replace" and audio_backup_value != expected_audio_backup)
            or installed_audio is not None
            or installed_lyric is not None
        ):
            raise TrackDownloadError("prepared recovery facts are inconsistent")
        if phase == "installed" and (
            candidate_audio is None
            or (operation == "replace" and audio_backup_value != expected_audio_backup)
            or installed_audio is None
            or (candidate_lyric is None) != (installed_lyric is None)
        ):
            raise TrackDownloadError("installed recovery facts are inconsistent")

        transaction = _TrackTransaction(
            job_id=job_id,
            video_id=video_id,
            operation=operation,
            target=target,
            audio_backup=audio_backup_value,
            lyric_backup=lyric_backup_value,
            original_audio=original_audio,
            candidate_audio=candidate_audio,
            original_lyric=original_lyric,
            candidate_lyric=candidate_lyric,
            installed_audio=installed_audio,
            installed_lyric=installed_lyric,
            phase=phase,
        )
        self._transaction_target(transaction_path, transaction)
        return transaction

    def _transaction_directories(self) -> list[Path]:
        if not self._base_path.exists():
            return []
        if self._base_path.is_symlink():
            raise TrackDownloadError("configured root must not be a symlink")
        transactions: list[Path] = []
        for root, directories, _files in os.walk(
            self._base_path,
            topdown=True,
            followlinks=False,
        ):
            for name in list(directories):
                candidate = Path(root) / name
                if candidate.is_symlink():
                    directories.remove(name)
                    continue
                if name.startswith(
                    (
                        ".yubal-replace-",
                        ".yubal-recovery-",
                        ".yubal-resolved-",
                        ".yubal-new-",
                    )
                ):
                    transactions.append(candidate)
                    directories.remove(name)
        return transactions

    def _validate_transaction_directory(self, transaction_path: Path) -> None:
        if not transaction_path.name.startswith(
            (".yubal-replace-", ".yubal-recovery-")
        ):
            raise TrackDownloadError("recovery directory name is invalid")
        directory = self._files.open_directory(transaction_path)
        os.close(directory)

    @staticmethod
    def _manifest_string(payload: dict[str, Any], key: str) -> str:
        value = payload[key]
        if not isinstance(value, str) or not value or "\x00" in value:
            raise TrackDownloadError(f"recovery manifest {key} is invalid")
        return value

    @staticmethod
    def _snapshot_payload(snapshot: _FileSnapshot) -> dict[str, Any]:
        identity = snapshot.identity
        return {
            "device": identity.device,
            "inode": identity.inode,
            "mode": identity.mode,
            "size": identity.size,
            "modified_ns": identity.modified_ns,
            "changed_ns": identity.changed_ns,
            "sha256": snapshot.digest.hex(),
        }

    @classmethod
    def _optional_snapshot_payload(
        cls,
        snapshot: _FileSnapshot | None,
    ) -> dict[str, Any] | None:
        return None if snapshot is None else cls._snapshot_payload(snapshot)

    @staticmethod
    def _snapshot_from_payload(value: Any) -> _FileSnapshot:
        keys = {
            "device",
            "inode",
            "mode",
            "size",
            "modified_ns",
            "changed_ns",
            "sha256",
        }
        if not isinstance(value, dict) or set(value) != keys:
            raise TrackDownloadError("recovery file snapshot is invalid")
        integer_values: dict[str, int] = {}
        for key in keys - {"sha256"}:
            item = value[key]
            if type(item) is not int or item < 0:
                raise TrackDownloadError("recovery file identity is invalid")
            integer_values[key] = item
        digest_value = value["sha256"]
        if not isinstance(digest_value, str) or len(digest_value) != 64:
            raise TrackDownloadError("recovery file digest is invalid")
        try:
            digest = bytes.fromhex(digest_value)
        except ValueError as exc:
            raise TrackDownloadError("recovery file digest is invalid") from exc
        return _FileSnapshot(
            identity=_FileIdentity(
                device=integer_values["device"],
                inode=integer_values["inode"],
                mode=integer_values["mode"],
                size=integer_values["size"],
                modified_ns=integer_values["modified_ns"],
                changed_ns=integer_values["changed_ns"],
            ),
            digest=digest,
        )

    @classmethod
    def _optional_snapshot_from_payload(
        cls,
        value: Any,
    ) -> _FileSnapshot | None:
        return None if value is None else cls._snapshot_from_payload(value)

    def _library_relative(self, target: Path) -> str:
        try:
            root = self._base_path.resolve(strict=True)
            resolved = target.resolve(strict=True)
            return resolved.relative_to(root).as_posix()
        except (OSError, ValueError) as exc:
            raise TrackDownloadError(
                "replacement target is not library-relative"
            ) from exc

    def _ensure_library_root(self) -> None:
        self._files.ensure_root()

    def _ensure_library_target(self, relative: PurePosixPath) -> Path:
        """Create regular parent directories without accepting symlink components."""
        self._ensure_library_root()
        target = self._base_path.joinpath(*relative.parts)
        parent = self._files.open_directory(target.parent, create=True)
        os.close(parent)
        return target

    def _library_target(self, raw: str) -> Path:
        relative = self._validated_relative_path(raw)
        target = self._base_path.joinpath(*relative.parts)
        parent = self._files.open_directory(target.parent)
        os.close(parent)
        return target

    def _validated_relative_path(self, raw: str) -> PurePosixPath:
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
        return posix

    def _fsync_directory(self, path: Path) -> None:
        self._files.fsync_directory(path)

    def _fsync_file(self, path: Path) -> None:
        descriptor = self._files.open_file(
            path,
            os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0),
        )
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    @staticmethod
    def _check_cancelled(cancel_token: CancelToken) -> None:
        if cancel_token.is_cancelled:
            raise CancellationError("Track operation cancelled")

    def _record_failure(self, video_id: str, error: BaseException) -> None:
        try:
            self._catalog.record_failure(video_id, str(error))
        except Exception:
            logger.exception("Could not persist individual-track failure")

    def _reconcile(self, video_id: str) -> None:
        try:
            self._catalog.reconcile(video_id)
        except Exception:
            logger.exception("Could not reconcile catalog state after cancellation")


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
