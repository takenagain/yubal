"""Tests for SyncService audio quality propagation."""

from pathlib import Path
from unittest.mock import MagicMock, patch

from yubal import AudioCodec, CancelToken, DownloadConfig
from yubal.models.enums import ContentKind, VideoType
from yubal.models.progress import ExtractProgress, PlaylistProgress
from yubal.models.results import PlaylistDownloadResult
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal_api.services.sync_service import SyncCallbacks, SyncService


class TestSyncServiceAudioQuality:
    """Tests for audio_quality flowing from SyncService to DownloadConfig."""

    def test_quality_passed_to_download_config(self, tmp_path: Path) -> None:
        """audio_quality should be forwarded to DownloadConfig.quality."""
        service = SyncService(
            base_path=tmp_path,
            audio_format="opus",
            audio_quality=7,
        )

        with patch(
            "yubal_api.services.sync_service.create_playlist_downloader"
        ) as mock_create:
            mock_create.return_value = None  # We only care about the config

            try:
                service.run(
                    "https://example.com", None, __import__("yubal").CancelToken()
                )
            except Exception:
                pass  # Expected to fail since downloader is None

            config = mock_create.call_args[0][0]
            assert isinstance(config.download, DownloadConfig)
            assert config.download.quality == 7

    def test_quality_defaults_to_zero(self, tmp_path: Path) -> None:
        """audio_quality should default to 0 (best) when not specified."""
        service = SyncService(base_path=tmp_path, audio_format="opus")
        assert service.audio_quality == 0

    def test_quality_with_different_codecs(self, tmp_path: Path) -> None:
        """audio_quality should propagate regardless of codec."""
        for codec in ["opus", "mp3", "m4a"]:
            service = SyncService(
                base_path=tmp_path,
                audio_format=codec,
                audio_quality=3,
            )

            with patch(
                "yubal_api.services.sync_service.create_playlist_downloader"
            ) as mock_create:
                mock_create.return_value = None

                try:
                    service.run(
                        "https://example.com",
                        None,
                        __import__("yubal").CancelToken(),
                    )
                except Exception:
                    pass

                config = mock_create.call_args[0][0]
                assert config.download.quality == 3
                assert config.download.codec == AudioCodec(codec)

    def test_no_cache_passed_to_playlist_config(self, tmp_path: Path) -> None:
        """The API workflow should pass cache bypass to the Yubal service."""
        service = SyncService(base_path=tmp_path, audio_format="opus")

        with patch(
            "yubal_api.services.sync_service.create_playlist_downloader"
        ) as mock_create:
            mock_create.return_value = None

            try:
                service.run(
                    "https://example.com",
                    None,
                    __import__("yubal").CancelToken(),
                    no_cache=True,
                )
            except Exception:
                pass

            config = mock_create.call_args[0][0]
            assert config.no_cache is True

    def test_callbacks_are_forwarded_to_the_core_downloader(
        self, tmp_path: Path
    ) -> None:
        """API callbacks adapt to yubal's dependency-free hooks."""
        service = SyncService(base_path=tmp_path, audio_format="opus")
        callbacks = SyncCallbacks(
            on_extracted=lambda _tracks: None,
            on_result=lambda _result: None,
        )

        with patch(
            "yubal_api.services.sync_service.create_playlist_downloader"
        ) as mock_create:
            downloader = MagicMock()
            downloader.download_playlist.return_value = iter([])
            downloader.get_result.return_value = None
            mock_create.return_value = downloader

            result = service.run(
                "https://example.com",
                None,
                __import__("yubal").CancelToken(),
                callbacks=callbacks,
            )

        assert result.success is False
        assert mock_create.call_args.kwargs["on_extracted"] is callbacks.on_extracted
        assert mock_create.call_args.kwargs["on_result"] is callbacks.on_result

    def test_metadata_only_reaches_the_core_playlist_configuration(
        self, tmp_path: Path
    ) -> None:
        """Catalog jobs preserve extraction configuration but skip media phases."""
        service = SyncService(base_path=tmp_path, audio_format="opus")

        with patch(
            "yubal_api.services.sync_service.create_playlist_downloader"
        ) as mock_create:
            downloader = MagicMock()
            downloader.download_playlist.return_value = iter([])
            downloader.get_result.return_value = None
            mock_create.return_value = downloader

            service.run(
                "https://example.com",
                None,
                __import__("yubal").CancelToken(),
                metadata_only=True,
            )

        assert mock_create.call_args.args[0].metadata_only is True

    def test_metadata_only_finalizes_content_after_short_last_extraction_progress(
        self, tmp_path: Path
    ) -> None:
        """A skipped playlist tail cannot leave catalog content_info preliminary."""
        track = TrackMetadata(
            source_video_id="source",
            atv_video_id="canonical",
            title="Song",
            artists=["Artist"],
            album="Album",
            album_artists=["Album Artist"],
            track_number=1,
            year="2026",
            video_type=VideoType.ATV,
        )
        playlist = PlaylistInfo(
            playlist_id="playlist",
            title="Partial source",
            author="Owner",
            kind=ContentKind.PLAYLIST,
        )
        extract_progress = ExtractProgress(
            current=1,
            total=3,
            playlist_total=3,
            skipped_by_reason={},
            track=track,
            playlist_info=playlist,
        )

        with patch(
            "yubal_api.services.sync_service.create_playlist_downloader"
        ) as mock_create:
            downloader = MagicMock()
            downloader.download_playlist.return_value = iter(
                [
                    PlaylistProgress(
                        phase="extracting",
                        current=1,
                        total=3,
                        extract_progress=extract_progress,
                    )
                ]
            )
            downloader.get_result.return_value = PlaylistDownloadResult(
                playlist_info=playlist,
                download_results=[],
            )
            mock_create.return_value = downloader

            result = SyncService(tmp_path).run(
                "https://music.youtube.com/playlist?list=partial",
                None,
                CancelToken(),
                metadata_only=True,
            )

        assert result.success is True
        assert result.content_info is not None
        assert result.content_info.track_count == 1
        assert result.content_info.artist == "Owner"
