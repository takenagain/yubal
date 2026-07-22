"""Disk-backed playlist metadata snapshots for interrupted downloads."""

from __future__ import annotations

import logging
import os
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from yubal.exceptions import PlaylistParseError
from yubal.models.enums import SkipReason
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal.utils.url import parse_playlist_id

logger = logging.getLogger(__name__)

CACHE_DIR = Path("_Playlists") / ".yubal-resume"
CACHE_SCHEMA_VERSION = 1


class PlaylistResumeSnapshot(BaseModel):
    """Complete extracted metadata plus the completion state of one run."""

    model_config = ConfigDict(frozen=True)

    schema_version: Literal[1] = CACHE_SCHEMA_VERSION
    url: str
    playlist_id: str
    max_items: int | None = None
    playlist_total: int
    skipped_by_reason: dict[SkipReason, int] = Field(default_factory=dict)
    playlist_info: PlaylistInfo
    tracks: list[TrackMetadata]
    complete: bool = False
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    completed_at: datetime | None = None


class PlaylistResumeCache:
    """Persist and recover metadata for an interrupted playlist run.

    Snapshots are written atomically beneath the downloaded media tree so they
    receive the same ZFS snapshot/replication protection as the audio files.
    Only incomplete snapshots are eligible for resume; a completed snapshot is
    retained for inspection but the next scheduled sync refreshes upstream.
    """

    def __init__(self, base_path: Path) -> None:
        self._directory = base_path / CACHE_DIR

    def load_incomplete(
        self, url: str, max_items: int | None
    ) -> PlaylistResumeSnapshot | None:
        """Load a compatible incomplete snapshot, if one exists."""
        path = self.path_for(url)
        if path is None or not path.exists():
            return None
        try:
            snapshot = PlaylistResumeSnapshot.model_validate_json(path.read_text())
        except (OSError, ValueError):
            logger.warning("Ignoring invalid playlist resume cache: %s", path)
            return None
        if (
            snapshot.complete
            or snapshot.url != url
            or snapshot.max_items != max_items
            or not snapshot.tracks
        ):
            return None
        return snapshot

    def save_incomplete(
        self,
        *,
        url: str,
        max_items: int | None,
        playlist_total: int,
        skipped_by_reason: dict[SkipReason, int],
        playlist_info: PlaylistInfo,
        tracks: list[TrackMetadata],
    ) -> Path | None:
        """Atomically replace the snapshot before media download begins."""
        path = self.path_for(url)
        if path is None:
            return None
        snapshot = PlaylistResumeSnapshot(
            url=url,
            playlist_id=playlist_info.playlist_id,
            max_items=max_items,
            playlist_total=playlist_total,
            skipped_by_reason=skipped_by_reason,
            playlist_info=playlist_info,
            tracks=tracks,
        )
        return path if self._write(path, snapshot) else None

    def mark_complete(self, url: str) -> None:
        """Retain the metadata but prevent it from hiding future changes."""
        path = self.path_for(url)
        if path is None or not path.exists():
            return
        try:
            snapshot = PlaylistResumeSnapshot.model_validate_json(path.read_text())
            completed = snapshot.model_copy(
                update={"complete": True, "completed_at": datetime.now(UTC)}
            )
            self._write(path, completed)
        except (OSError, ValueError):
            logger.warning("Failed to complete playlist resume cache: %s", path)

    def path_for(self, url: str) -> Path | None:
        """Return a filesystem-safe path for a playlist URL."""
        try:
            playlist_id = parse_playlist_id(url)
        except PlaylistParseError:
            return None
        safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", playlist_id)[:160]
        if not safe_id:
            return None
        return self._directory / f"{safe_id}.json"

    def _write(self, path: Path, snapshot: PlaylistResumeSnapshot) -> bool:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=path.parent,
                prefix=f".{path.name}.",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temp_path = Path(handle.name)
                handle.write(snapshot.model_dump_json(indent=2))
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, path)
            self._sync_directory(path.parent)
            return True
        except OSError:
            logger.warning("Failed to persist playlist resume cache: %s", path)
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)
            return False

    @staticmethod
    def _sync_directory(directory: Path) -> None:
        """Flush the atomic rename when the platform supports directory fsync."""
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        try:
            descriptor = os.open(directory, flags)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        except OSError:
            logger.debug("Directory fsync is unavailable for %s", directory)
