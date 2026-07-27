"""Tests for PlaylistDownloadService pipeline."""

import json
import logging
from collections.abc import Iterator
from pathlib import Path
from typing import Protocol, cast
from unittest.mock import MagicMock

import pytest
from yubal.config import DownloadConfig, PlaylistDownloadConfig
from yubal.exceptions import CancellationError
from yubal.models.cancel import CancelToken
from yubal.models.enums import (
    ContentKind,
    DownloadStatus,
    MatchResult,
    SkipReason,
    VideoType,
)
from yubal.models.progress import DownloadProgress, ExtractProgress
from yubal.models.results import DownloadResult
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal.services.artifacts import ArtifactPaths
from yubal.services.playlist_download_service import PlaylistDownloadService


class _FailedDownloadLogRecord(Protocol):
    """LogRecord fields added by PlaylistDownloadService failed-download logging."""

    status: str
    track_title: str
    track_artist: str


@pytest.fixture
def single_track_metadata() -> TrackMetadata:
    """Single track metadata."""
    return TrackMetadata(
        atv_video_id="Vgpv5PtWsn4",
        omv_video_id=None,
        title="A COLD PLAY",
        artists=["The Kid LAROI"],
        album="A COLD PLAY",
        album_artists=["The Kid LAROI"],
        track_number=1,
        total_tracks=1,
        year="2025",
        cover_url="https://example.com/cover.jpg",
        video_type=VideoType.ATV,
    )


@pytest.fixture
def single_track_playlist_info() -> PlaylistInfo:
    """Playlist info for single track."""
    return PlaylistInfo(
        playlist_id="Vgpv5PtWsn4",
        title="A COLD PLAY",
        cover_url="https://example.com/cover.jpg",
        kind=ContentKind.TRACK,
    )


class TestDownloadTrack:
    """Tests for downloading single tracks via unified extract() API."""

    def test_download_single_track_url(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """Should download a single track from a watch URL via extract()."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
        )

        # Create ExtractProgress that extract() would yield for single track
        extract_progress = ExtractProgress(
            current=1,
            total=1,
            playlist_total=1,
            skipped_by_reason={},
            track=single_track_metadata,
            playlist_info=single_track_playlist_info,
        )

        mock_extractor = MagicMock()
        mock_extractor.extract.return_value = iter([extract_progress])

        mock_downloader = MagicMock()
        download_result = DownloadResult(
            track=single_track_metadata,
            status=DownloadStatus.SUCCESS,
            output_path=tmp_path / "test.opus",
        )
        download_progress = DownloadProgress(
            current=1,
            total=1,
            result=download_result,
        )
        mock_downloader.download_tracks.return_value = iter([download_progress])

        mock_composer = MagicMock()
        mock_composer.compose.return_value = ArtifactPaths()

        service = PlaylistDownloadService(
            config=config,
            extractor=mock_extractor,
            downloader=mock_downloader,
            composer=mock_composer,
        )

        # Consume the generator
        list(service.download_playlist("https://music.youtube.com/watch?v=Vgpv5PtWsn4"))

        # Verify extract() was called (unified API for all URL types)
        mock_extractor.extract.assert_called_once()

        # Verify download was called with the track
        mock_downloader.download_tracks.assert_called_once()

    def test_logs_failed_downloads_at_end(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Should list failed downloads after the download phase."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
            apply_replaygain=False,
        )

        extract_progress = ExtractProgress(
            current=1,
            total=1,
            playlist_total=1,
            skipped_by_reason={},
            track=single_track_metadata,
            playlist_info=single_track_playlist_info,
        )

        mock_extractor = MagicMock()
        mock_extractor.extract.return_value = iter([extract_progress])

        failed_result = DownloadResult(
            track=single_track_metadata,
            status=DownloadStatus.FAILED,
            error="Video unavailable",
        )
        mock_downloader = MagicMock()
        mock_downloader.download_tracks.return_value = iter(
            [DownloadProgress(current=1, total=1, result=failed_result)]
        )

        mock_composer = MagicMock()
        mock_composer.compose.return_value = ArtifactPaths()

        service = PlaylistDownloadService(
            config=config,
            extractor=mock_extractor,
            downloader=mock_downloader,
            composer=mock_composer,
        )

        with caplog.at_level(logging.WARNING):
            list(
                service.download_playlist(
                    "https://music.youtube.com/watch?v=Vgpv5PtWsn4"
                )
            )

        messages = [record.getMessage() for record in caplog.records]
        assert "Failed Downloads (1 track)" in messages
        assert "The Kid LAROI - A COLD PLAY: Video unavailable" in messages

        failed_record = cast(
            _FailedDownloadLogRecord,
            next(
                record
                for record in caplog.records
                if record.getMessage()
                == "The Kid LAROI - A COLD PLAY: Video unavailable"
            ),
        )
        assert failed_record.status == "failed"
        assert failed_record.track_title == "A COLD PLAY"
        assert failed_record.track_artist == "The Kid LAROI"

    def test_playlist_url_uses_extract(self, tmp_path: Path) -> None:
        """Should use extract() for playlist URLs."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
        )

        mock_extractor = MagicMock()
        mock_extractor.extract.return_value = iter([])  # Empty playlist

        service = PlaylistDownloadService(
            config=config,
            extractor=mock_extractor,
        )

        # Consume the generator
        list(
            service.download_playlist(
                "https://music.youtube.com/playlist?list=PLtest123"
            )
        )

        # Verify extract() was called (unified API for all URL types)
        mock_extractor.extract.assert_called_once()


class TestPipelineCancellation:
    """Tests for cancellation propagation through the pipeline."""

    def test_cancellation_during_extraction_propagates(self, tmp_path: Path) -> None:
        """CancellationError during extraction should propagate."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
        )

        mock_extractor = MagicMock()
        mock_extractor.extract.side_effect = CancellationError("Operation cancelled")

        service = PlaylistDownloadService(
            config=config,
            extractor=mock_extractor,
        )

        token = CancelToken()

        with pytest.raises(CancellationError):
            list(
                service.download_playlist(
                    "https://music.youtube.com/playlist?list=PLtest",
                    cancel_token=token,
                )
            )

    def test_pipeline_passes_cancel_token_to_extractor(self, tmp_path: Path) -> None:
        """Pipeline should pass cancel_token to extractor.extract()."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
        )

        mock_extractor = MagicMock()
        mock_extractor.extract.return_value = iter([])

        service = PlaylistDownloadService(
            config=config,
            extractor=mock_extractor,
        )

        token = CancelToken()
        list(
            service.download_playlist(
                "https://music.youtube.com/playlist?list=PLtest",
                cancel_token=token,
            )
        )

        # Verify cancel_token was passed through
        mock_extractor.extract.assert_called_once()
        call_kwargs = mock_extractor.extract.call_args
        assert call_kwargs.kwargs.get("cancel_token") is token


class TestCatalogCallbacks:
    """Dependency-free pipeline callback contracts for catalog consumers."""

    def test_callbacks_fire_once_after_complete_extraction_and_for_each_result(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """Catalog callbacks see extraction before emitted download outcomes."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
        )
        extractor = MagicMock()
        extractor.extract.return_value = iter(
            [
                ExtractProgress(
                    current=1,
                    total=1,
                    playlist_total=1,
                    skipped_by_reason={},
                    track=single_track_metadata,
                    playlist_info=single_track_playlist_info,
                )
            ]
        )
        skipped = DownloadResult(
            track=single_track_metadata,
            status=DownloadStatus.SKIPPED,
            skip_reason=SkipReason.FILE_EXISTS,
            output_path=tmp_path / "already.opus",
        )
        downloader = MagicMock()
        downloader.download_tracks.return_value = iter(
            [DownloadProgress(current=1, total=1, result=skipped)]
        )
        events: list[tuple[str, object]] = []

        service = PlaylistDownloadService(
            config=config,
            extractor=extractor,
            downloader=downloader,
            composer=MagicMock(compose=MagicMock(return_value=ArtifactPaths())),
            on_extracted=lambda tracks: events.append(("extracted", tuple(tracks))),
            on_result=lambda result: events.append(("result", result)),
        )

        list(service.download_playlist("https://music.youtube.com/playlist?list=test"))

        assert events == [("extracted", (single_track_metadata,)), ("result", skipped)]

    def test_metadata_only_extracts_and_catalogs_without_media_services(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Cataloging must not construct a downloader, composer, or ReplayGain."""

        class UnexpectedService:
            def __init__(self, *_args: object, **_kwargs: object) -> None:
                raise AssertionError("metadata-only work constructed a media service")

        monkeypatch.setattr(
            "yubal.services.playlist_download_service.DownloadService",
            UnexpectedService,
        )
        monkeypatch.setattr(
            "yubal.services.playlist_download_service.PlaylistArtifactsService",
            UnexpectedService,
        )
        monkeypatch.setattr(
            "yubal.services.playlist_download_service.ReplayGainService",
            UnexpectedService,
        )
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            metadata_only=True,
            apply_replaygain=True,
        )
        extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [
                        ExtractProgress(
                            current=1,
                            total=1,
                            playlist_total=1,
                            skipped_by_reason={},
                            track=single_track_metadata,
                            playlist_info=single_track_playlist_info,
                        )
                    ]
                )
            )
        )
        events: list[tuple[str, object]] = []

        service = PlaylistDownloadService(
            config=config,
            client=MagicMock(),
            extractor=extractor,
            on_extracted=lambda tracks: events.append(("extracted", tuple(tracks))),
            on_result=lambda result: events.append(("result", result)),
        )
        progress = list(
            service.download_playlist("https://music.youtube.com/playlist?list=test")
        )

        assert [item.phase for item in progress] == ["extracting"]
        assert events == [("extracted", (single_track_metadata,))]
        result = service.get_result()
        assert result is not None
        assert result.download_results == []

    @pytest.mark.parametrize(
        ("updates", "ascii_filenames", "relative_path"),
        [
            (
                {},
                False,
                Path("The Kid LAROI/2025 - A COLD PLAY/01 - A COLD PLAY.opus"),
            ),
            (
                {
                    "source_video_id": "unmatched",
                    "atv_video_id": None,
                    "match_result": MatchResult.UNMATCHED,
                },
                False,
                Path("_Unmatched/The Kid LAROI - A COLD PLAY [unmatched].opus"),
            ),
            (
                {
                    "source_video_id": "unofficial",
                    "atv_video_id": None,
                    "match_result": MatchResult.UNOFFICIAL,
                },
                False,
                Path("_Unofficial/The Kid LAROI - A COLD PLAY [unofficial].opus"),
            ),
            (
                {
                    "title": "Jóga",
                    "album": "Homogenic",
                    "album_artists": ["Björk"],
                    "year": "1997",
                    "track_number": 2,
                },
                True,
                Path("Bjork/1997 - Homogenic/02 - Joga.opus"),
            ),
        ],
    )
    def test_metadata_only_reports_existing_files_using_normal_path_plan(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        updates: dict[str, object],
        ascii_filenames: bool,
        relative_path: Path,
    ) -> None:
        """Local catalog matches emit real skip results after membership."""

        class UnexpectedService:
            def __init__(self, *_args: object, **_kwargs: object) -> None:
                raise AssertionError("metadata-only work constructed a media service")

        for dependency in (
            "DownloadService",
            "PlaylistArtifactsService",
            "ReplayGainService",
        ):
            monkeypatch.setattr(
                f"yubal.services.playlist_download_service.{dependency}",
                UnexpectedService,
            )

        track = single_track_metadata.model_copy(update=updates)
        expected = tmp_path / relative_path
        expected.parent.mkdir(parents=True)
        expected.write_bytes(b"fixture audio")
        extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [
                        ExtractProgress(
                            current=1,
                            total=1,
                            playlist_total=1,
                            skipped_by_reason={},
                            track=track,
                            playlist_info=single_track_playlist_info,
                        )
                    ]
                )
            )
        )
        events: list[tuple[str, object]] = []
        service = PlaylistDownloadService(
            config=PlaylistDownloadConfig(
                download=DownloadConfig(
                    base_path=tmp_path,
                    ascii_filenames=ascii_filenames,
                ),
                metadata_only=True,
                apply_replaygain=True,
            ),
            client=MagicMock(),
            extractor=extractor,
            on_extracted=lambda tracks: events.append(("extracted", tuple(tracks))),
            on_result=lambda result: events.append(("result", result)),
        )

        list(service.download_playlist("https://music.youtube.com/playlist?list=test"))

        assert events[0] == ("extracted", (track,))
        result_event = events[1]
        assert result_event[0] == "result"
        result = cast(DownloadResult, result_event[1])
        assert result == DownloadResult(
            track=track,
            status=DownloadStatus.SKIPPED,
            output_path=expected,
            video_id_used=track.video_id,
            skip_reason=SkipReason.FILE_EXISTS,
        )
        final = service.get_result()
        assert final is not None
        assert final.download_results == [result]

    @pytest.mark.parametrize(
        "unsafe_kind", ["file_symlink", "parent_symlink", "directory"]
    )
    def test_metadata_only_rejects_non_regular_or_escaped_planned_paths(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
        unsafe_kind: str,
    ) -> None:
        """Catalog discovery never trusts symlinks, escapes, or directories."""
        track = single_track_metadata.model_copy(
            update={
                "source_video_id": "unmatched",
                "atv_video_id": None,
                "match_result": MatchResult.UNMATCHED,
            }
        )
        relative = Path("_Unmatched/The Kid LAROI - A COLD PLAY [unmatched].opus")
        expected = tmp_path / relative
        outside = tmp_path.parent / f"outside-{unsafe_kind}"
        outside.mkdir()
        if unsafe_kind == "file_symlink":
            expected.parent.mkdir()
            target = outside / "song.opus"
            target.write_bytes(b"outside")
            expected.symlink_to(target)
        elif unsafe_kind == "parent_symlink":
            target = outside / expected.name
            target.write_bytes(b"outside")
            expected.parent.symlink_to(outside, target_is_directory=True)
        else:
            expected.mkdir(parents=True)

        extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [
                        ExtractProgress(
                            current=1,
                            total=1,
                            playlist_total=1,
                            skipped_by_reason={},
                            track=track,
                            playlist_info=single_track_playlist_info,
                        )
                    ]
                )
            )
        )
        results: list[DownloadResult] = []
        service = PlaylistDownloadService(
            config=PlaylistDownloadConfig(
                download=DownloadConfig(base_path=tmp_path),
                metadata_only=True,
            ),
            client=MagicMock(),
            extractor=extractor,
            on_result=results.append,
        )

        list(service.download_playlist("https://music.youtube.com/playlist?list=test"))

        assert results == []

    def test_extraction_callback_never_runs_after_partial_extraction_error(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """Partial extraction retains the prior snapshot by emitting no callback."""
        config = PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
        )
        extractor = MagicMock()

        def partial_extraction() -> Iterator[ExtractProgress]:
            yield ExtractProgress(
                current=1,
                total=2,
                playlist_total=2,
                skipped_by_reason={},
                track=single_track_metadata,
                playlist_info=single_track_playlist_info,
            )
            raise RuntimeError("source disconnected")

        extractor.extract.return_value = partial_extraction()
        extracted: list[tuple[TrackMetadata, ...]] = []
        service = PlaylistDownloadService(
            config=config,
            extractor=extractor,
            on_extracted=lambda tracks: extracted.append(tuple(tracks)),
        )

        with pytest.raises(RuntimeError, match="source disconnected"):
            list(
                service.download_playlist(
                    "https://music.youtube.com/playlist?list=test"
                )
            )

        assert extracted == []

    def test_extraction_callback_never_runs_for_empty_extraction(
        self, tmp_path: Path
    ) -> None:
        """An empty source has no complete catalog snapshot to replace."""
        config = PlaylistDownloadConfig(download=DownloadConfig(base_path=tmp_path))
        extracted: list[tuple[TrackMetadata, ...]] = []
        service = PlaylistDownloadService(
            config=config,
            extractor=MagicMock(extract=MagicMock(return_value=iter([]))),
            on_extracted=lambda tracks: extracted.append(tuple(tracks)),
        )

        list(service.download_playlist("https://music.youtube.com/playlist?list=test"))

        assert extracted == []

    def test_callback_error_propagates_and_prevents_completion(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """Persistence callback failures surface instead of losing catalog data."""
        config = PlaylistDownloadConfig(download=DownloadConfig(base_path=tmp_path))
        extractor = MagicMock()
        extractor.extract.return_value = iter(
            [
                ExtractProgress(
                    current=1,
                    total=1,
                    playlist_total=1,
                    skipped_by_reason={},
                    track=single_track_metadata,
                    playlist_info=single_track_playlist_info,
                )
            ]
        )
        service = PlaylistDownloadService(
            config=config,
            extractor=extractor,
            on_extracted=lambda _tracks: (_ for _ in ()).throw(
                RuntimeError("catalog unavailable")
            ),
        )

        with pytest.raises(RuntimeError, match="catalog unavailable"):
            list(
                service.download_playlist(
                    "https://music.youtube.com/playlist?list=test"
                )
            )
        assert service.get_result() is None

    def test_result_callback_error_propagates_and_prevents_completion(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """A per-result failure cannot hide behind a completed playlist."""
        config = PlaylistDownloadConfig(download=DownloadConfig(base_path=tmp_path))
        extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [
                        ExtractProgress(
                            current=1,
                            total=1,
                            playlist_total=1,
                            skipped_by_reason={},
                            track=single_track_metadata,
                            playlist_info=single_track_playlist_info,
                        )
                    ]
                )
            )
        )
        downloader = MagicMock(
            download_tracks=MagicMock(
                return_value=iter(
                    [
                        DownloadProgress(
                            current=1,
                            total=1,
                            result=DownloadResult(
                                track=single_track_metadata,
                                status=DownloadStatus.FAILED,
                                error="upstream failure",
                            ),
                        )
                    ]
                )
            )
        )
        service = PlaylistDownloadService(
            config=config,
            extractor=extractor,
            downloader=downloader,
            on_result=lambda _result: (_ for _ in ()).throw(
                RuntimeError("catalog write failed")
            ),
        )

        with pytest.raises(RuntimeError, match="catalog write failed"):
            list(
                service.download_playlist(
                    "https://music.youtube.com/playlist?list=test"
                )
            )
        assert service.get_result() is None


class TestPlaylistResume:
    """Tests for disk-backed resume metadata in the playlist pipeline."""

    url = "https://music.youtube.com/playlist?list=PLresume123"

    @staticmethod
    def _config(tmp_path: Path, *, no_cache: bool = False) -> PlaylistDownloadConfig:
        return PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path),
            generate_m3u=False,
            save_cover=False,
            apply_replaygain=False,
            no_cache=no_cache,
        )

    @staticmethod
    def _extract_progress(
        track: TrackMetadata, playlist_info: PlaylistInfo
    ) -> ExtractProgress:
        return ExtractProgress(
            current=1,
            total=1,
            playlist_total=1,
            skipped_by_reason={},
            track=track,
            playlist_info=playlist_info,
        )

    def test_interrupted_run_resumes_without_upstream_fetch(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """An interrupted download should replay metadata from disk next time."""
        playlist_info = single_track_playlist_info.model_copy(
            update={"playlist_id": "PLresume123", "kind": ContentKind.PLAYLIST}
        )
        extractor = MagicMock()
        extractor.extract.return_value = iter(
            [self._extract_progress(single_track_metadata, playlist_info)]
        )
        interrupted_downloader = MagicMock()
        interrupted_downloader.download_tracks.side_effect = CancellationError(
            "shutdown"
        )

        first_service = PlaylistDownloadService(
            config=self._config(tmp_path),
            extractor=extractor,
            downloader=interrupted_downloader,
        )
        with pytest.raises(CancellationError):
            list(first_service.download_playlist(self.url))

        manifest = tmp_path / "_Playlists/.yubal-resume/PLresume123.json"
        assert manifest.exists()
        assert json.loads(manifest.read_text())["complete"] is False

        resumed_extractor = MagicMock()
        resumed_extractor.extract.side_effect = AssertionError(
            "resume contacted YouTube Music"
        )
        resumed_downloader = MagicMock()
        resumed_downloader.download_tracks.return_value = iter(
            [
                DownloadProgress(
                    current=1,
                    total=1,
                    result=DownloadResult(
                        track=single_track_metadata,
                        status=DownloadStatus.SKIPPED,
                        skip_reason=SkipReason.FILE_EXISTS,
                    ),
                )
            ]
        )
        composer = MagicMock()
        composer.compose.return_value = ArtifactPaths()

        resumed_service = PlaylistDownloadService(
            config=self._config(tmp_path),
            extractor=resumed_extractor,
            downloader=resumed_downloader,
            composer=composer,
        )
        list(resumed_service.download_playlist(self.url))

        resumed_extractor.extract.assert_not_called()
        resumed_tracks = resumed_downloader.download_tracks.call_args.args[0]
        assert resumed_tracks == [single_track_metadata]
        assert json.loads(manifest.read_text())["complete"] is True

    def test_no_cache_bypasses_incomplete_resume_metadata(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """--no-cache should force a fresh extraction despite a resume file."""
        playlist_info = single_track_playlist_info.model_copy(
            update={"playlist_id": "PLresume123", "kind": ContentKind.PLAYLIST}
        )
        stale_track = single_track_metadata.model_copy(update={"title": "Stale"})

        stale_extractor = MagicMock()
        stale_extractor.extract.return_value = iter(
            [self._extract_progress(stale_track, playlist_info)]
        )
        interrupted_downloader = MagicMock()
        interrupted_downloader.download_tracks.side_effect = CancellationError(
            "shutdown"
        )
        with pytest.raises(CancellationError):
            list(
                PlaylistDownloadService(
                    config=self._config(tmp_path),
                    extractor=stale_extractor,
                    downloader=interrupted_downloader,
                ).download_playlist(self.url)
            )

        fresh_extractor = MagicMock()
        fresh_extractor.extract.return_value = iter(
            [self._extract_progress(single_track_metadata, playlist_info)]
        )
        fresh_downloader = MagicMock()
        fresh_downloader.download_tracks.side_effect = CancellationError("stop")

        with pytest.raises(CancellationError):
            list(
                PlaylistDownloadService(
                    config=self._config(tmp_path, no_cache=True),
                    extractor=fresh_extractor,
                    downloader=fresh_downloader,
                ).download_playlist(self.url)
            )

        fresh_extractor.extract.assert_called_once()
        manifest = tmp_path / "_Playlists/.yubal-resume/PLresume123.json"
        document = json.loads(manifest.read_text())
        assert document["tracks"][0]["title"] == single_track_metadata.title

    def test_resumed_snapshot_calls_extraction_before_each_result_without_fetching(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """A complete resume snapshot produces fresh-data catalog events in order."""
        playlist_info = single_track_playlist_info.model_copy(
            update={"playlist_id": "PLresume123", "kind": ContentKind.PLAYLIST}
        )
        initial_extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [self._extract_progress(single_track_metadata, playlist_info)]
                )
            )
        )
        interrupted_downloader = MagicMock(
            download_tracks=MagicMock(side_effect=CancellationError("shutdown"))
        )
        with pytest.raises(CancellationError):
            list(
                PlaylistDownloadService(
                    config=self._config(tmp_path),
                    extractor=initial_extractor,
                    downloader=interrupted_downloader,
                ).download_playlist(self.url)
            )

        resumed_extractor = MagicMock()
        resumed_extractor.extract.side_effect = AssertionError(
            "resume fetched upstream"
        )
        resumed_result = DownloadResult(
            track=single_track_metadata,
            status=DownloadStatus.SKIPPED,
            skip_reason=SkipReason.FILE_EXISTS,
        )
        resumed_downloader = MagicMock(
            download_tracks=MagicMock(
                return_value=iter(
                    [DownloadProgress(current=1, total=1, result=resumed_result)]
                )
            )
        )
        events: list[tuple[str, object]] = []
        resumed_service = PlaylistDownloadService(
            config=self._config(tmp_path),
            extractor=resumed_extractor,
            downloader=resumed_downloader,
            composer=MagicMock(compose=MagicMock(return_value=ArtifactPaths())),
            on_extracted=lambda tracks: events.append(("extracted", tuple(tracks))),
            on_result=lambda result: events.append(("result", result)),
        )

        list(resumed_service.download_playlist(self.url))

        resumed_extractor.extract.assert_not_called()
        assert events == [
            ("extracted", (single_track_metadata,)),
            ("result", resumed_result),
        ]

    def test_resumed_snapshot_callback_error_propagates(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """Persistence failures during resumed extraction remain visible."""
        playlist_info = single_track_playlist_info.model_copy(
            update={"playlist_id": "PLresume123", "kind": ContentKind.PLAYLIST}
        )
        initial_extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [self._extract_progress(single_track_metadata, playlist_info)]
                )
            )
        )
        with pytest.raises(CancellationError):
            list(
                PlaylistDownloadService(
                    config=self._config(tmp_path),
                    extractor=initial_extractor,
                    downloader=MagicMock(
                        download_tracks=MagicMock(
                            side_effect=CancellationError("shutdown")
                        )
                    ),
                ).download_playlist(self.url)
            )

        resumed_extractor = MagicMock()
        resumed_extractor.extract.side_effect = AssertionError(
            "resume fetched upstream"
        )
        resumed_service = PlaylistDownloadService(
            config=self._config(tmp_path),
            extractor=resumed_extractor,
            on_extracted=lambda _tracks: (_ for _ in ()).throw(
                RuntimeError("catalog unavailable")
            ),
        )

        with pytest.raises(RuntimeError, match="catalog unavailable"):
            list(resumed_service.download_playlist(self.url))
        resumed_extractor.extract.assert_not_called()
        assert resumed_service.get_result() is None


class TestStrictPostprocessing:
    """Replacement staging promotes optional media processing to hard failures."""

    def test_strict_replaygain_failure_prevents_pipeline_completion(
        self,
        single_track_metadata: TrackMetadata,
        single_track_playlist_info: PlaylistInfo,
        tmp_path: Path,
    ) -> None:
        """Enabled ReplayGain must succeed before staged audio can be committed."""
        output = tmp_path / "Song.opus"
        output.write_bytes(b"audio")
        extractor = MagicMock(
            extract=MagicMock(
                return_value=iter(
                    [
                        ExtractProgress(
                            current=1,
                            total=1,
                            playlist_total=1,
                            skipped_by_reason={},
                            track=single_track_metadata,
                            playlist_info=single_track_playlist_info,
                        )
                    ]
                )
            )
        )
        result = DownloadResult(
            track=single_track_metadata,
            status=DownloadStatus.SUCCESS,
            output_path=output,
        )
        downloader = MagicMock(
            download_tracks=MagicMock(
                return_value=iter([DownloadProgress(current=1, total=1, result=result)])
            )
        )
        replaygain = MagicMock()
        replaygain.apply_replaygain.return_value = False
        service = PlaylistDownloadService(
            config=PlaylistDownloadConfig(
                download=DownloadConfig(
                    base_path=tmp_path,
                    strict_postprocessing=True,
                ),
                generate_m3u=False,
                save_cover=False,
                apply_replaygain=True,
            ),
            extractor=extractor,
            downloader=downloader,
            composer=MagicMock(compose=MagicMock(return_value=ArtifactPaths())),
            replaygain=replaygain,
        )

        with pytest.raises(RuntimeError, match="ReplayGain"):
            list(
                service.download_playlist(
                    "https://music.youtube.com/watch?v=Vgpv5PtWsn4"
                )
            )
        assert service.get_result() is None
