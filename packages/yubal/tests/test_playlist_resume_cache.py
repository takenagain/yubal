"""Tests for durable playlist resume metadata."""

import json
from pathlib import Path

from yubal.models.enums import ContentKind, SkipReason, VideoType
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal.services.playlist_resume_cache import PlaylistResumeCache

PLAYLIST_URL = "https://music.youtube.com/playlist?list=PLresume123"


def _playlist_info() -> PlaylistInfo:
    return PlaylistInfo(
        playlist_id="PLresume123",
        title="Resume me",
        kind=ContentKind.PLAYLIST,
    )


def _track() -> TrackMetadata:
    return TrackMetadata(
        atv_video_id="track123",
        title="Saved track",
        artists=["Artist"],
        album="Album",
        album_artists=["Artist"],
        video_type=VideoType.ATV,
    )


def test_round_trip_incomplete_snapshot(tmp_path: Path) -> None:
    """Complete extracted metadata should survive a process restart."""
    cache = PlaylistResumeCache(tmp_path)

    path = cache.save_incomplete(
        url=PLAYLIST_URL,
        max_items=None,
        playlist_total=2,
        skipped_by_reason={SkipReason.REGION_UNAVAILABLE: 1},
        playlist_info=_playlist_info(),
        tracks=[_track()],
    )

    assert path == tmp_path / "_Playlists/.yubal-resume/PLresume123.json"
    assert path is not None and path.exists()
    snapshot = cache.load_incomplete(PLAYLIST_URL, None)
    assert snapshot is not None
    assert snapshot.tracks == [_track()]
    assert snapshot.playlist_total == 2
    assert snapshot.skipped_by_reason == {SkipReason.REGION_UNAVAILABLE: 1}


def test_completed_snapshot_is_retained_but_not_reused(tmp_path: Path) -> None:
    """A successful run should force the next sync to refresh upstream."""
    cache = PlaylistResumeCache(tmp_path)
    path = cache.save_incomplete(
        url=PLAYLIST_URL,
        max_items=None,
        playlist_total=1,
        skipped_by_reason={},
        playlist_info=_playlist_info(),
        tracks=[_track()],
    )
    assert path is not None

    cache.mark_complete(PLAYLIST_URL)

    assert cache.load_incomplete(PLAYLIST_URL, None) is None
    document = json.loads(path.read_text())
    assert document["complete"] is True
    assert document["completed_at"] is not None


def test_incompatible_or_invalid_snapshot_is_ignored(tmp_path: Path) -> None:
    """Changed limits and corrupt cache files must never block a fresh fetch."""
    cache = PlaylistResumeCache(tmp_path)
    path = cache.save_incomplete(
        url=PLAYLIST_URL,
        max_items=None,
        playlist_total=1,
        skipped_by_reason={},
        playlist_info=_playlist_info(),
        tracks=[_track()],
    )
    assert path is not None

    assert cache.load_incomplete(PLAYLIST_URL, 200) is None

    path.write_text("not JSON")
    assert cache.load_incomplete(PLAYLIST_URL, None) is None
