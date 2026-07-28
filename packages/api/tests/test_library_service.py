"""Focused service tests for filesystem-aware catalog projections."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from sqlalchemy.engine import Engine
from yubal_api.db.track_repository import CatalogTrack, TrackRepository
from yubal_api.services.library_service import LibraryService


def _library_service(
    engine: Engine,
    base_path: Path,
) -> tuple[LibraryService, TrackRepository]:
    tracks = TrackRepository(engine)
    return (
        LibraryService(
            MagicMock(),
            tracks,
            MagicMock(),
            MagicMock(),
            MagicMock(),
            base_path,
        ),
        tracks,
    )


def _record_measurement(
    tracks: TrackRepository,
    video_id: str,
    measured_at: datetime,
) -> str:
    output_path = f"Artist/Album/{video_id}.opus"
    tracks.upsert_track(
        CatalogTrack(
            video_id=video_id,
            position=1,
            title=f"Title {video_id}",
            artist="Artist",
        )
    )
    tracks.update_download_result(
        video_id,
        status="downloaded",
        output_path=output_path,
        codec="opus",
        bitrate_kbps=256,
        measured_at=measured_at,
    )
    return output_path


def test_latest_quality_does_not_stat_older_rows_after_newest_usable(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A healthy newest row makes filesystem cost independent of catalog size."""
    service, tracks = _library_service(engine, tmp_path)
    _record_measurement(
        tracks,
        "older",
        datetime(2026, 7, 28, 10, tzinfo=UTC),
    )
    newest_path = _record_measurement(
        tracks,
        "newest",
        datetime(2026, 7, 28, 11, tzinfo=UTC),
    )
    checked: list[str | None] = []

    def usable(output_path: str | None) -> Path:
        checked.append(output_path)
        return tmp_path / "usable.opus"

    monkeypatch.setattr(service, "_usable_file", usable)

    latest = service.latest_quality()

    assert latest is not None
    assert latest.video_id == "newest"
    assert checked == [newest_path]


def test_latest_quality_skips_stale_newest_then_stops_at_next_usable(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale latest path cannot hide the next real measured output."""
    service, tracks = _library_service(engine, tmp_path)
    _record_measurement(
        tracks,
        "older",
        datetime(2026, 7, 28, 9, tzinfo=UTC),
    )
    usable_path = _record_measurement(
        tracks,
        "usable",
        datetime(2026, 7, 28, 10, tzinfo=UTC),
    )
    stale_path = _record_measurement(
        tracks,
        "stale",
        datetime(2026, 7, 28, 11, tzinfo=UTC),
    )
    checked: list[str | None] = []

    def usable(output_path: str | None) -> Path | None:
        checked.append(output_path)
        return tmp_path / "usable.opus" if output_path == usable_path else None

    monkeypatch.setattr(service, "_usable_file", usable)

    latest = service.latest_quality()

    assert latest is not None
    assert latest.video_id == "usable"
    assert checked == [stale_path, usable_path]


def test_latest_quality_falls_back_beyond_the_first_bounded_page(
    engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """More than one page of stale rows still yields the next usable measurement."""
    service, tracks = _library_service(engine, tmp_path)
    newest = datetime(2026, 7, 28, 12, tzinfo=UTC)
    paths = [
        _record_measurement(
            tracks,
            f"video-{index:03d}",
            newest - timedelta(seconds=index),
        )
        for index in range(102)
    ]
    checked: list[str | None] = []
    usable_path = paths[100]

    def usable(output_path: str | None) -> Path | None:
        checked.append(output_path)
        return tmp_path / "usable.opus" if output_path == usable_path else None

    monkeypatch.setattr(service, "_usable_file", usable)

    latest = service.latest_quality()

    assert latest is not None
    assert latest.video_id == "video-100"
    assert checked == paths[:101]
