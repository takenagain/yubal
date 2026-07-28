"""Bridge completed Yubal sync events into the durable local track catalog."""

import re
import stat
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from uuid import UUID

from yubal.models.enums import DownloadStatus, SkipReason
from yubal.models.results import DownloadResult
from yubal.models.track import TrackMetadata

from yubal_api.db.track import TrackRecord
from yubal_api.db.track_repository import CatalogTrack, TrackPage, TrackRepository
from yubal_api.services.rooted_filesystem import RootedFilesystem

_ERROR_LIMIT = 500


@dataclass(frozen=True, slots=True)
class AudioProperties:
    """Technical facts measured from one saved audio file."""

    codec: str | None
    bitrate_kbps: float | None
    sample_rate_hz: int | None
    channels: int | None


AudioProber = Callable[[Path], AudioProperties]


def library_relative(base_path: Path, output: Path) -> str:
    """Return a resolved library-relative path, rejecting containment escapes."""
    resolved_base = base_path.resolve()
    resolved_output = output.resolve()
    try:
        return resolved_output.relative_to(resolved_base).as_posix()
    except ValueError as exc:
        raise ValueError("output path is outside the configured library") from exc


def probe_audio(path: Path) -> AudioProperties:
    """Measure local audio with the same MediaFile semantics as Yubal results."""
    from mediafile import MediaFile

    media = MediaFile(path)
    bitrate = media.bitrate
    bitrate_kbps = None
    if bitrate is not None:
        bitrate_kbps = float(bitrate / 1000)
    return AudioProperties(
        codec=str(media.format).lower() if media.format else None,
        bitrate_kbps=bitrate_kbps,
        sample_rate_hz=int(media.samplerate) if media.samplerate else None,
        channels=int(media.channels) if media.channels else None,
    )


class CatalogService:
    """Persist successful extraction snapshots and local download observations."""

    def __init__(
        self,
        repository: TrackRepository,
        base_path: Path,
        *,
        audio_prober: AudioProber = probe_audio,
    ) -> None:
        self._repository = repository
        self._base_path = base_path
        self._files = RootedFilesystem(base_path, ValueError)
        self._audio_prober = audio_prober

    def replace_membership(
        self, subscription_id: UUID, tracks: Sequence[TrackMetadata]
    ) -> None:
        """Atomically replace one completed subscription extraction snapshot."""
        self._repository.replace_membership(
            subscription_id,
            [
                CatalogTrack(
                    video_id=track.video_id,
                    position=position,
                    title=track.title,
                    artist=track.artist,
                    album=track.album,
                    album_artist=track.album_artist,
                    year=self._year(track.year),
                    duration_seconds=track.duration_seconds,
                    thumbnail_url=track.cover_url,
                )
                for position, track in enumerate(tracks, start=1)
            ],
        )

    def record_result(self, result: DownloadResult) -> TrackRecord | None:
        """Persist one emitted download outcome without trusting its output path."""
        output_path = result.output_path
        if result.status == DownloadStatus.SUCCESS and output_path is not None:
            return self.probe_existing(result.track.video_id, output_path)
        if (
            result.status == DownloadStatus.SKIPPED
            and result.skip_reason == SkipReason.FILE_EXISTS
            and output_path is not None
        ):
            return self.probe_existing(result.track.video_id, output_path)
        if result.status == DownloadStatus.FAILED:
            return self.record_failure(
                result.track.video_id,
                result.error or "unknown download error",
            )
        return None

    def probe_existing(self, video_id: str, path: Path) -> TrackRecord:
        """Record a verified output while treating probe failure as unknown quality."""
        relative_path = library_relative(self._base_path, path)
        if not path.resolve().is_file():
            raise ValueError("output path must resolve to a regular file")
        try:
            measured = self._audio_prober(path)
        except Exception:
            measured = AudioProperties(None, None, None, None)
        return self._repository.record_success(
            video_id,
            relative_path,
            codec=measured.codec,
            bitrate_kbps=measured.bitrate_kbps,
            sample_rate_hz=measured.sample_rate_hz,
            channels=measured.channels,
        )

    def get(self, video_id: str) -> TrackRecord | None:
        """Return one canonical catalog record."""
        return self._repository.get_track(video_id)

    def record_failure(self, video_id: str, error: str) -> TrackRecord:
        """Persist a bounded display-safe failure without erasing prior file facts."""
        return self._repository.record_failure(
            video_id,
            self._sanitize_error(error),
        )

    def restore_downloaded(self, video_id: str) -> TrackRecord:
        """Restore the usable-file state after a cancelled replacement attempt."""
        track = self._repository.get_track(video_id)
        if track is None:
            raise KeyError(video_id)
        if track.output_path is None:
            raise ValueError("cannot restore downloaded state without an output path")
        return self._repository.update_download_result(
            video_id,
            status="downloaded",
            last_error=None,
        )

    def restore_intent(
        self,
        video_id: str,
        *,
        replace_existing: bool,
    ) -> TrackRecord:
        """Re-publish a recovered pending job's durable catalog intent."""
        track = self._repository.get_track(video_id)
        if track is None:
            raise KeyError(video_id)
        available_output = False
        if replace_existing and track.output_path is not None:
            try:
                target = self._trusted_persisted_output(track.output_path)
                details = self._files.stat(target)
                available_output = details is not None and stat.S_ISREG(details.st_mode)
            except (OSError, ValueError):
                pass
        status = "replacing" if available_output else "queued"
        return self._repository.update_download_result(
            video_id,
            status=status,
            last_error=None,
        )

    def reconcile(self, video_id: str) -> TrackRecord:
        """Replace transient intent with facts from a trusted persisted path.

        Cancellation may happen before a worker starts or while it is staging media.
        A catalog row must therefore be derived from the filesystem rather than from
        whether the cancelled intent said ``queued`` or ``replacing``.
        """
        track = self._repository.get_track(video_id)
        if track is None:
            raise KeyError(video_id)
        if track.output_path is None:
            return self._repository.update_download_result(
                video_id,
                status="unknown",
                last_error=None,
                codec=None,
                bitrate_kbps=None,
                sample_rate_hz=None,
                channels=None,
                measured_at=None,
                downloaded_at=None,
            )
        try:
            target = self._trusted_persisted_output(track.output_path)
            if not target.exists():
                return self._repository.update_download_result(
                    video_id,
                    status="missing",
                    last_error=None,
                    codec=None,
                    bitrate_kbps=None,
                    sample_rate_hz=None,
                    channels=None,
                    measured_at=None,
                    downloaded_at=None,
                )
            if not target.is_file():
                raise ValueError("persisted output is not a regular file")
            return self.probe_existing(video_id, target)
        except Exception:
            return self.record_failure(
                video_id,
                "catalog reconciliation rejected the persisted output",
            )

    def list_membership(self, subscription_id: UUID) -> TrackPage:
        """Return the complete ordered membership for service-level assertions."""
        return self._repository.list_subscription_tracks(subscription_id)

    def _trusted_persisted_output(self, raw: str) -> Path:
        """Resolve a canonical library-relative path without following symlinks."""
        if "\x00" in raw or "\\" in raw:
            raise ValueError("persisted output path is invalid")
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
            raise ValueError("persisted output path is invalid")
        current = self._base_path
        if current.is_symlink():
            raise ValueError("library root must not be a symlink")
        for part in posix.parts:
            current = current / part
            if current.is_symlink():
                raise ValueError("persisted output path contains a symlink")
        resolved_base = self._base_path.resolve(strict=True)
        resolved = current.resolve(strict=False)
        resolved.relative_to(resolved_base)
        return current

    @staticmethod
    def _year(value: str | None) -> int | None:
        try:
            return int(value) if value else None
        except ValueError:
            return None

    @staticmethod
    def _sanitize_error(error: str | None) -> str:
        header_pattern = re.compile(r"(?i)^\s*(authorization|cookie)\s*(?::|=)\s*.*$")
        headers_redacted = "\n".join(
            (
                f"{match.group(1)}: [redacted]"
                if (match := header_pattern.match(line))
                else line
            )
            for line in (error or "unknown download error").splitlines()
        )
        normalized = " ".join(headers_redacted.split())
        redacted = re.sub(
            r"(?i)\b(token|cookie|auth(?:orization)?)\s*(?:=|:)\s*"
            r"(?:bearer\s+)?[^\s,;]+",
            lambda match: f"{match.group(1)}=[redacted]",
            normalized,
        )
        return redacted[:_ERROR_LIMIT]
