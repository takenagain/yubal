"""Safe individual download and atomic replacement service tests."""

import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from yubal import AudioCodec, CancellationError, CancelToken
from yubal.models.enums import ContentKind, DownloadStatus
from yubal.models.results import DownloadResult, PlaylistDownloadResult
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal_api.db.track import TrackRecord
from yubal_api.services.catalog_service import AudioProperties
from yubal_api.services.track_download_service import (
    SingleTrackPipeline,
    TrackDownloadError,
    TrackDownloadService,
    YubalTrackPipeline,
)


def metadata(video_id: str = "video_1") -> TrackMetadata:
    """Return full extracted metadata, not the catalog's display-only projection."""
    return TrackMetadata(
        source_video_id=video_id,
        atv_video_id=video_id,
        title="Song",
        artists=["Artist"],
        album="Album",
        album_artists=["Artist"],
        track_number=1,
        total_tracks=1,
        year="2026",
        duration_seconds=180,
    )


def catalog_track(output_path: str | None = "Artist/Album/Song.opus") -> TrackRecord:
    """Return one canonical catalog row with durable download facts."""
    return TrackRecord(
        video_id="video_1",
        title="Song",
        artist="Artist",
        album="Album",
        output_path=output_path,
        download_status="downloaded" if output_path else "missing",
        codec="opus" if output_path else None,
        bitrate_kbps=256.0 if output_path else None,
        sample_rate_hz=48_000 if output_path else None,
        channels=2 if output_path else None,
    )


class CatalogDouble:
    """Stateful catalog boundary preserving already-known file facts on failure."""

    def __init__(self, record: TrackRecord) -> None:
        self.record = record
        self.probed: list[tuple[str, Path]] = []
        self.fail_probe = False
        self.failure_messages: list[str] = []
        self.restored = 0

    def get(self, video_id: str) -> TrackRecord | None:
        return self.record if video_id == self.record.video_id else None

    def probe_existing(self, video_id: str, path: Path) -> TrackRecord:
        self.probed.append((video_id, path))
        if self.fail_probe:
            raise OSError("catalog persistence unavailable")
        self.record.output_path = path.as_posix()
        self.record.download_status = "downloaded"
        self.record.last_error = None
        self.record.codec = "opus"
        self.record.bitrate_kbps = 256.0
        return self.record

    def record_failure(self, video_id: str, error: str) -> TrackRecord:
        assert video_id == self.record.video_id
        self.failure_messages.append(error)
        self.record.download_status = "failed"
        self.record.last_error = error
        return self.record

    def restore_downloaded(self, video_id: str) -> TrackRecord:
        assert video_id == self.record.video_id
        self.restored += 1
        self.record.download_status = "downloaded"
        self.record.last_error = None
        return self.record


class PipelineDouble:
    """External single-track pipeline double with real staged filesystem effects."""

    def __init__(
        self,
        *,
        error: Exception | None = None,
        output_count: int = 1,
        symlink_output: bool = False,
        result_status: DownloadStatus = DownloadStatus.SUCCESS,
        on_run: Callable[[Path], None] | None = None,
    ) -> None:
        self.error = error
        self.output_count = output_count
        self.symlink_output = symlink_output
        self.result_status = result_status
        self.on_run = on_run
        self.calls: list[tuple[str, Path, bool]] = []

    def run(
        self,
        url: str,
        base_path: Path,
        cancel_token: CancelToken,
        *,
        strict_postprocessing: bool,
    ) -> DownloadResult:
        self.calls.append((url, base_path, strict_postprocessing))
        if self.error is not None:
            raise self.error
        if self.on_run is not None:
            self.on_run(base_path)
        base_path.mkdir(parents=True, exist_ok=True)
        output = base_path / "Artist" / "Album" / "Song.opus"
        if self.output_count:
            output.parent.mkdir(parents=True, exist_ok=True)
            if self.symlink_output:
                external = base_path.parent / "outside.opus"
                external.write_bytes(b"outside")
                output.symlink_to(external)
            else:
                output.write_bytes(b"replacement")
        for index in range(1, self.output_count):
            (output.parent / f"extra-{index}.opus").write_bytes(b"extra")
        return DownloadResult(
            track=metadata(),
            status=self.result_status,
            output_path=output
            if self.result_status == DownloadStatus.SUCCESS
            else None,
            error=(
                "pipeline reported failure"
                if self.result_status == DownloadStatus.FAILED
                else None
            ),
        )


def measured(codec: str = "opus") -> Callable[[Path], AudioProperties]:
    """Create a deterministic audio probe boundary."""

    def probe(_path: Path) -> AudioProperties:
        return AudioProperties(codec, 258.2, 48_000, 2)

    return probe


def make_service(
    library: Path,
    catalog: CatalogDouble,
    pipeline: SingleTrackPipeline,
    *,
    codec: AudioCodec = AudioCodec.OPUS,
    probe: Callable[[Path], AudioProperties] | None = None,
    replacer: Callable[[Path, Path], None] = os.replace,
) -> TrackDownloadService:
    """Construct the real service around narrow external-boundary doubles."""
    return TrackDownloadService(
        catalog=catalog,
        base_path=library,
        audio_format=codec,
        pipeline=pipeline,
        audio_prober=probe or measured(),
        atomic_replacer=replacer,
    )


@pytest.fixture
def existing_track(tmp_path: Path) -> tuple[Path, CatalogDouble, Path]:
    """Create a trusted existing target and its catalog row."""
    library = tmp_path / "library"
    target = library / "Artist" / "Album" / "Song.opus"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"original")
    return library, CatalogDouble(catalog_track()), target


def test_normal_download_skips_network_for_trusted_existing_file(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A regular indexed file is measured locally instead of downloaded again."""
    library, catalog, target = existing_track
    pipeline = PipelineDouble()

    result = make_service(library, catalog, pipeline).download("video_1", CancelToken())

    assert result.output_path == target
    assert pipeline.calls == []
    assert catalog.probed == [("video_1", target)]


def test_missing_normal_download_uses_exact_url_and_normal_pipeline(
    tmp_path: Path,
) -> None:
    """A missing track is fully extracted/downloaded with the normal Yubal behavior."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))
    pipeline = PipelineDouble()

    result = make_service(library, catalog, pipeline).download("video_1", CancelToken())

    assert pipeline.calls == [
        (
            "https://music.youtube.com/watch?v=video_1",
            library,
            False,
        )
    ]
    assert result.output_path == library / "Artist" / "Album" / "Song.opus"
    assert catalog.probed == [("video_1", result.output_path)]


def test_failed_download_result_is_not_treated_as_success(tmp_path: Path) -> None:
    """Direct execution inspects DownloadResult rather than workflow success."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))

    with pytest.raises(TrackDownloadError, match="pipeline reported failure"):
        make_service(
            library,
            catalog,
            PipelineDouble(result_status=DownloadStatus.FAILED),
        ).download("video_1", CancelToken())

    assert catalog.record.output_path is None
    assert catalog.record.codec is None
    assert catalog.record.downloaded_at is None
    assert catalog.record.download_status == "failed"


def test_redownload_with_missing_indexed_original_becomes_normal_download(
    tmp_path: Path,
) -> None:
    """A stale catalog path cannot force replacement against a nonexistent file."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track())
    pipeline = PipelineDouble()

    result = make_service(library, catalog, pipeline).redownload(
        "video_1", CancelToken()
    )

    assert pipeline.calls == [
        ("https://music.youtube.com/watch?v=video_1", library, False)
    ]
    assert result.replaced is False


def test_redownload_atomically_replaces_valid_staged_audio(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A verified same-filesystem staging result replaces bytes at the stable path."""
    library, catalog, target = existing_track
    playlist = library / "playlist.m3u8"
    playlist.write_text("Artist/Album/Song.opus\n")
    pipeline = PipelineDouble()
    replacements: list[tuple[Path, Path]] = []

    def replace(source: Path, destination: Path) -> None:
        replacements.append((source, destination))
        os.replace(source, destination)

    result = make_service(library, catalog, pipeline, replacer=replace).redownload(
        "video_1", CancelToken()
    )

    assert result.output_path == target
    assert result.replaced is True
    assert target.read_bytes() == b"replacement"
    assert playlist.read_text() == "Artist/Album/Song.opus\n"
    assert len(replacements) == 1
    staged, destination = replacements[0]
    assert destination == target
    assert staged.parent.parent.parent.parent == target.parent
    assert not list(target.parent.glob(".yubal-replace-*"))


@pytest.mark.parametrize(
    "error",
    [
        OSError("download failed"),
        RuntimeError("conversion failed"),
        RuntimeError("tagging failed"),
        RuntimeError("normalization failed"),
    ],
)
def test_pipeline_failure_preserves_original_and_catalog_facts(
    existing_track: tuple[Path, CatalogDouble, Path],
    error: Exception,
) -> None:
    """Every pre-commit media failure leaves both bytes and prior facts intact."""
    library, catalog, target = existing_track
    original_facts = (
        catalog.record.output_path,
        catalog.record.codec,
        catalog.record.bitrate_kbps,
        catalog.record.sample_rate_hz,
        catalog.record.channels,
        catalog.record.downloaded_at,
    )

    with pytest.raises(type(error), match=str(error)):
        make_service(library, catalog, PipelineDouble(error=error)).redownload(
            "video_1", CancelToken()
        )

    assert target.read_bytes() == b"original"
    assert (
        catalog.record.output_path,
        catalog.record.codec,
        catalog.record.bitrate_kbps,
        catalog.record.sample_rate_hz,
        catalog.record.channels,
        catalog.record.downloaded_at,
    ) == original_facts
    assert catalog.record.download_status == "failed"
    assert not list(target.parent.glob(".yubal-replace-*"))


def test_probe_failure_preserves_original(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Unprobeable staged output is rejected before the atomic commit."""
    library, catalog, target = existing_track

    def fail_probe(_path: Path) -> AudioProperties:
        raise ValueError("not audio")

    with pytest.raises(ValueError, match="not audio"):
        make_service(library, catalog, PipelineDouble(), probe=fail_probe).redownload(
            "video_1", CancelToken()
        )

    assert target.read_bytes() == b"original"


@pytest.mark.parametrize(
    ("configured", "measured_codec"),
    [
        (AudioCodec.OPUS, "mp3"),
        (AudioCodec.MP3, "opus"),
        (AudioCodec.M4A, "opus"),
    ],
)
def test_wrong_codec_preserves_original(
    existing_track: tuple[Path, CatalogDouble, Path],
    configured: AudioCodec,
    measured_codec: str,
) -> None:
    """A valid audio file in the wrong configured codec cannot replace the target."""
    library, catalog, target = existing_track

    with pytest.raises(TrackDownloadError, match="codec"):
        make_service(
            library,
            catalog,
            PipelineDouble(),
            codec=configured,
            probe=measured(measured_codec),
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"


@pytest.mark.parametrize(
    ("configured", "measured_codec", "suffix"),
    [
        (AudioCodec.OPUS, "ogg", ".opus"),
        (AudioCodec.MP3, "mpeg", ".mp3"),
        (AudioCodec.M4A, "aac", ".m4a"),
        (AudioCodec.M4A, "mp4", ".m4a"),
    ],
)
def test_codec_container_families_are_normalized(
    tmp_path: Path,
    configured: AudioCodec,
    measured_codec: str,
    suffix: str,
) -> None:
    """Equivalent probe container names satisfy the configured codec family."""
    library = tmp_path / "library"
    target = library / "Artist" / "Album" / f"Song{suffix}"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"original")
    catalog = CatalogDouble(catalog_track(target.relative_to(library).as_posix()))

    class MatchingPipeline:
        def run(
            self,
            url: str,
            base_path: Path,
            cancel_token: CancelToken,
            *,
            strict_postprocessing: bool,
        ) -> DownloadResult:
            del url, cancel_token, strict_postprocessing
            output = base_path / f"Song{suffix}"
            output.write_bytes(b"replacement")
            return DownloadResult(
                track=metadata(),
                status=DownloadStatus.SUCCESS,
                output_path=output,
            )

    result = make_service(
        library,
        catalog,
        MatchingPipeline(),
        codec=configured,
        probe=measured(measured_codec),
    ).redownload("video_1", CancelToken())

    assert result.output_path == target
    assert target.read_bytes() == b"replacement"


@pytest.mark.parametrize(
    "unsafe_path",
    [
        "",
        ".",
        "/absolute/Song.opus",
        "../escape.opus",
        "Artist/../Song.opus",
        "Artist//Song.opus",
        "Artist\\Song.opus",
        "C:\\Music\\Song.opus",
        "C:relative.opus",
        "Artist/Song.opus\x00",
        "Artist/Song.mp3",
    ],
)
def test_redownload_rejects_untrusted_persisted_paths(
    tmp_path: Path,
    unsafe_path: str,
) -> None:
    """Persisted path data is revalidated as hostile before filesystem access."""
    library = tmp_path / "library"
    library.mkdir()
    catalog = CatalogDouble(catalog_track(unsafe_path))
    pipeline = PipelineDouble()

    with pytest.raises(TrackDownloadError, match=r"path|suffix"):
        make_service(library, catalog, pipeline).redownload("video_1", CancelToken())

    assert pipeline.calls == []


@pytest.mark.parametrize("unsafe_kind", ["file_symlink", "parent_symlink", "directory"])
def test_redownload_rejects_symlinks_and_non_files(
    tmp_path: Path,
    unsafe_kind: str,
) -> None:
    """Only a contained non-symlink regular target is replaceable."""
    library = tmp_path / "library"
    target = library / "Artist" / "Album" / "Song.opus"
    target.parent.mkdir(parents=True)
    if unsafe_kind == "file_symlink":
        outside = tmp_path / "outside.opus"
        outside.write_bytes(b"outside")
        target.symlink_to(outside)
    elif unsafe_kind == "parent_symlink":
        target.parent.rmdir()
        outside_dir = tmp_path / "outside"
        outside_dir.mkdir()
        (outside_dir / "Song.opus").write_bytes(b"outside")
        target.parent.symlink_to(outside_dir, target_is_directory=True)
    else:
        target.mkdir()
    catalog = CatalogDouble(catalog_track())

    with pytest.raises(
        TrackDownloadError,
        match=r"regular|symlink|contained",
    ):
        make_service(library, catalog, PipelineDouble()).redownload(
            "video_1", CancelToken()
        )


@pytest.mark.parametrize(
    ("output_count", "symlink_output"),
    [(0, False), (2, False), (1, True)],
)
def test_invalid_staging_preserves_original_and_cleans_private_directory(
    existing_track: tuple[Path, CatalogDouble, Path],
    output_count: int,
    symlink_output: bool,
) -> None:
    """Missing, ambiguous, or symlinked staging output never reaches replace."""
    library, catalog, target = existing_track

    with pytest.raises(TrackDownloadError, match="staged"):
        make_service(
            library,
            catalog,
            PipelineDouble(
                output_count=output_count,
                symlink_output=symlink_output,
            ),
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"
    assert not list(target.parent.glob(".yubal-replace-*"))


def test_atomic_replace_failure_preserves_original(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A failed commit operation cannot delete or truncate the old audio."""
    library, catalog, target = existing_track

    def fail_replace(_source: Path, _target: Path) -> None:
        raise OSError("replace failed")

    with pytest.raises(OSError, match="replace failed"):
        make_service(
            library,
            catalog,
            PipelineDouble(),
            replacer=fail_replace,
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"


def test_catalog_failure_after_atomic_install_rolls_back_original(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Rollback material remains available until post-commit catalog persistence."""
    library, catalog, target = existing_track
    catalog.fail_probe = True

    with pytest.raises(OSError, match="catalog persistence"):
        make_service(library, catalog, PipelineDouble()).redownload(
            "video_1", CancelToken()
        )

    assert target.read_bytes() == b"original"
    assert not list(target.parent.glob(".yubal-replace-*"))


def test_cancellation_after_staging_restores_original_catalog_status(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Cancellation retains original bytes and restores downloaded status/facts."""
    library, catalog, target = existing_track
    token = CancelToken()

    def cancel_after_download(_base_path: Path) -> None:
        token.cancel()

    with pytest.raises(CancellationError):
        make_service(
            library,
            catalog,
            PipelineDouble(on_run=cancel_after_download),
        ).redownload("video_1", token)

    assert target.read_bytes() == b"original"
    assert catalog.record.download_status == "downloaded"
    assert catalog.restored == 1


def test_target_identity_change_before_commit_is_not_overwritten(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A path swapped by another writer after staging fails final identity checks."""
    library, catalog, target = existing_track

    def swap_target(_staged: Path) -> AudioProperties:
        incoming = target.parent / "external-new.opus"
        incoming.write_bytes(b"external-new")
        os.replace(incoming, target)
        return AudioProperties("opus", 258.2, 48_000, 2)

    with pytest.raises(TrackDownloadError, match="changed"):
        make_service(
            library,
            catalog,
            PipelineDouble(),
            probe=swap_target,
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"external-new"


def test_unknown_catalog_track_fails_without_pipeline(tmp_path: Path) -> None:
    """A browser cannot invent a video ID that is absent from the local catalog."""
    catalog = CatalogDouble(catalog_track())
    pipeline = PipelineDouble()

    with pytest.raises(KeyError, match="unknown"):
        make_service(tmp_path, catalog, pipeline).download("unknown", CancelToken())

    assert pipeline.calls == []


def test_production_pipeline_reextracts_exact_url_with_all_pacing_and_retry_settings(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Direct songs retain the authenticated, polite configuration of playlist syncs."""
    captured: dict[str, Any] = {}
    download_result = DownloadResult(
        track=metadata(),
        status=DownloadStatus.SUCCESS,
        output_path=tmp_path / "Song.opus",
    )

    class Pipeline:
        def download_playlist(
            self, url: str, cancel_token: CancelToken
        ) -> list[object]:
            captured["url"] = url
            captured["cancel_token"] = cancel_token
            return []

        def get_result(self) -> PlaylistDownloadResult:
            return PlaylistDownloadResult(
                playlist_info=PlaylistInfo(
                    playlist_id="video_1",
                    title="Song",
                    kind=ContentKind.TRACK,
                ),
                download_results=[download_result],
            )

    cookies = tmp_path / "cookies.txt"
    cookies.write_text("# Netscape HTTP Cookie File\n")

    def factory(config: Any, *, cookies_path: Path) -> Pipeline:
        captured["config"] = config
        captured["cookies_path"] = cookies_path
        return Pipeline()

    monkeypatch.setattr(
        "yubal_api.services.track_download_service.create_playlist_downloader",
        factory,
    )
    pipeline = YubalTrackPipeline(
        audio_format=AudioCodec.OPUS,
        audio_quality=0,
        cookies_path=cookies,
        fetch_lyrics=True,
        ytmusic_lyrics_fallback=True,
        apply_replaygain=True,
        ascii_filenames=True,
        download_ugc=True,
        ytdlp_sleep_requests_seconds=1.5,
        ytdlp_sleep_interval_seconds=2.5,
        ytdlp_max_sleep_interval_seconds=6.0,
        ytdlp_max_retries=7,
        ytdlp_retry_backoff_base_seconds=3.0,
        ytdlp_retry_backoff_max_seconds=45.0,
        ytmusicapi_sleep_min_seconds=2.5,
        ytmusicapi_sleep_max_seconds=6.0,
        ytmusicapi_request_timeout_seconds=20.0,
        ytmusicapi_max_retries=8,
        ytmusicapi_retry_backoff_base_seconds=4.0,
        ytmusicapi_retry_backoff_max_seconds=60.0,
    )
    token = CancelToken()

    result = pipeline.run(
        "https://music.youtube.com/watch?v=video_1",
        tmp_path,
        token,
        strict_postprocessing=True,
    )

    config = captured["config"]
    assert captured["url"] == "https://music.youtube.com/watch?v=video_1"
    assert captured["cancel_token"] is token
    assert captured["cookies_path"] == cookies
    assert result is download_result
    assert config.download.base_path == tmp_path
    assert config.download.codec is AudioCodec.OPUS
    assert config.download.quality == 0
    assert config.download.fetch_lyrics is True
    assert config.download.ytmusic_lyrics_fallback is True
    assert config.download.ascii_filenames is True
    assert config.download.download_ugc is True
    assert config.download.request_sleep_seconds == 1.5
    assert config.download.download_sleep_min_seconds == 2.5
    assert config.download.download_sleep_max_seconds == 6.0
    assert config.download.max_retries == 7
    assert config.download.retry_backoff_base_seconds == 3.0
    assert config.download.retry_backoff_max_seconds == 45.0
    assert config.download.strict_postprocessing is True
    assert config.apply_replaygain is True
    assert config.generate_m3u is False
    assert config.save_cover is False
    assert config.api.request_sleep_min_seconds == 2.5
    assert config.api.request_sleep_max_seconds == 6.0
    assert config.api.request_timeout_seconds == 20.0
    assert config.api.max_retries == 8
    assert config.api.retry_backoff_base_seconds == 4.0
    assert config.api.retry_backoff_max_seconds == 60.0
