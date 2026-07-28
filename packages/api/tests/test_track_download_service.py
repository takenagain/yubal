"""Safe individual download and atomic replacement service tests."""

import json
import os
import stat
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from yubal import AudioCodec, CancellationError, CancelToken
from yubal.models.enums import ContentKind, DownloadStatus
from yubal.models.results import DownloadResult, PlaylistDownloadResult
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal_api.db.track import TrackRecord
from yubal_api.domain.enums import JobStatus
from yubal_api.services.catalog_service import AudioProperties
from yubal_api.services.track_download_service import (
    SingleTrackPipeline,
    TrackDownloadError,
    TrackDownloadService,
    TrackRollbackError,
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
        self.reconciled = 0
        self.restored_intents: list[bool] = []

    def get(self, video_id: str) -> TrackRecord | None:
        return self.record if video_id == self.record.video_id else None

    def probe_existing(self, video_id: str, path: Path) -> TrackRecord:
        self.probed.append((video_id, path))
        if self.fail_probe:
            raise OSError("catalog persistence unavailable")
        if self.record.output_path is None:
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

    def reconcile(self, video_id: str) -> TrackRecord:
        assert video_id == self.record.video_id
        self.reconciled += 1
        if self.record.output_path is None:
            self.record.download_status = "unknown"
        else:
            self.record.download_status = "downloaded"
        self.record.last_error = None
        return self.record

    def restore_intent(
        self,
        video_id: str,
        *,
        replace_existing: bool,
    ) -> TrackRecord:
        assert video_id == self.record.video_id
        self.restored_intents.append(replace_existing)
        self.record.download_status = (
            "replacing"
            if replace_existing and self.record.output_path is not None
            else "queued"
        )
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
        result_track: TrackMetadata | None = None,
        video_id_used: str | None = "video_1",
        lyric_bytes: bytes | None = None,
    ) -> None:
        self.error = error
        self.output_count = output_count
        self.symlink_output = symlink_output
        self.result_status = result_status
        self.on_run = on_run
        self.result_track = result_track
        self.video_id_used = video_id_used
        self.lyric_bytes = lyric_bytes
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
                external = base_path / "outside.opus"
                external.write_bytes(b"outside")
                output.symlink_to(external)
            else:
                output.write_bytes(b"replacement")
            if self.lyric_bytes is not None:
                output.with_suffix(".lrc").write_bytes(self.lyric_bytes)
        for index in range(1, self.output_count):
            (output.parent / f"extra-{index}.opus").write_bytes(b"extra")
        return DownloadResult(
            track=self.result_track or metadata(),
            status=self.result_status,
            output_path=output
            if self.result_status == DownloadStatus.SUCCESS
            else None,
            error=(
                "pipeline reported failure"
                if self.result_status == DownloadStatus.FAILED
                else None
            ),
            video_id_used=self.video_id_used,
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
    replacer: Callable[[Path, Path], None] | None = None,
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

    assert len(pipeline.calls) == 1
    url, private_staging, strict = pipeline.calls[0]
    assert url == "https://music.youtube.com/watch?v=video_1"
    assert private_staging.parent == Path("/proc") / str(os.getpid()) / "fd"
    assert private_staging.name.isdecimal()
    assert strict is False
    assert result.output_path == library / "Artist" / "Album" / "Song.opus"
    assert catalog.probed == [("video_1", result.output_path)]
    assert list(library.glob(".yubal-replace-*"))
    result.finalize()


def test_missing_download_succeeds_with_unknown_quality_when_local_probe_fails(
    tmp_path: Path,
) -> None:
    """A completed first download is usable even when optional quality probing fails."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))

    def fail_probe(_path: Path) -> AudioProperties:
        raise ValueError("unsupported audio probe")

    result = make_service(
        library,
        catalog,
        PipelineDouble(),
        probe=fail_probe,
    ).download("video_1", CancelToken())

    assert result.audio == AudioProperties(None, None, None, None)
    assert result.output_path.read_bytes() == b"replacement"
    assert catalog.probed == [("video_1", result.output_path)]


def test_missing_download_abort_removes_owned_audio_and_lyrics(
    tmp_path: Path,
) -> None:
    """A failed durable job removes only its verified first-install pair."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))
    outcome = make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    ).download("video_1", CancelToken(), job_id="new-abort")
    target = outcome.output_path

    outcome.abort()

    assert not target.exists()
    assert not target.with_suffix(".lrc").exists()
    assert not list(library.glob(".yubal-replace-*"))


@pytest.mark.parametrize("external_change", ["audio", "lyrics"])
def test_missing_download_abort_preserves_external_writer(
    tmp_path: Path,
    external_change: str,
) -> None:
    """A first-install rollback retains recovery if either output changed."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))
    outcome = make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    ).download(
        "video_1",
        CancelToken(),
        job_id=f"new-external-{external_change}",
    )
    target = outcome.output_path
    lyric = target.with_suffix(".lrc")
    changed = target if external_change == "audio" else lyric
    changed.write_bytes(f"external {external_change}".encode())

    with pytest.raises(TrackRollbackError):
        outcome.abort()

    assert changed.read_bytes() == f"external {external_change}".encode()
    assert len(list(library.glob(".yubal-recovery-*"))) == 1


def test_missing_download_cancellation_during_final_probe_removes_pair(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation after a first atomic install still aborts audio and lyrics."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))
    token = CancelToken()

    def cancel_after_install(
        _video_id: str,
        installed_audio: Path,
    ) -> TrackRecord:
        assert installed_audio.read_bytes() == b"replacement"
        assert installed_audio.with_suffix(".lrc").read_bytes() == b"new lyrics"
        token.cancel()
        return catalog.record

    monkeypatch.setattr(catalog, "probe_existing", cancel_after_install)

    with pytest.raises(CancellationError):
        make_service(
            library,
            catalog,
            PipelineDouble(lyric_bytes=b"new lyrics"),
        ).download(
            "video_1",
            token,
            job_id="new-cancel-final-probe",
        )

    target = library / "Artist" / "Album" / "Song.opus"
    assert not target.exists()
    assert not target.with_suffix(".lrc").exists()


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

    assert len(pipeline.calls) == 1
    url, private_staging, strict = pipeline.calls[0]
    assert url == "https://music.youtube.com/watch?v=video_1"
    assert private_staging.parent == Path("/proc") / str(os.getpid()) / "fd"
    assert private_staging.name.isdecimal()
    assert strict is False
    assert result.replaced is False
    result.finalize()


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
    assert destination.name == target.name
    assert staged.name == target.name
    transaction_directories = list(library.glob(".yubal-replace-*"))
    assert len(transaction_directories) == 1
    assert list(transaction_directories[0].glob(".original-backup.*"))
    result.finalize()
    assert not list(library.glob(".yubal-replace-*"))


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
    assert not list(library.glob(".yubal-replace-*"))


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
                video_id_used="video_1",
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


def test_first_install_parent_swap_cannot_link_into_symlink_target(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A parent rename/symlink race fails closed without creating outside media."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))
    album = library / "Artist" / "Album"
    detached_album = library / "Artist" / "Album-detached"
    outside_album = tmp_path / "outside"
    outside_album.mkdir()
    real_link = os.link
    swapped = False

    def swap_parent_before_link(
        source: str | os.PathLike[str],
        destination: str | os.PathLike[str],
        *args: Any,
        **kwargs: Any,
    ) -> None:
        nonlocal swapped
        source_value = Path(source)
        if not swapped:
            source_after_swap: Path | None = None
            if "src_dir_fd" not in kwargs:
                source_after_swap = detached_album / source_value.relative_to(album)
            album.rename(detached_album)
            album.symlink_to(outside_album, target_is_directory=True)
            swapped = True
            if source_after_swap is not None:
                source = source_after_swap
        real_link(source, destination, *args, **kwargs)

    monkeypatch.setattr(
        "yubal_api.services.track_download_service.os.link",
        swap_parent_before_link,
    )

    with pytest.raises(TrackRollbackError):
        make_service(library, catalog, PipelineDouble()).download(
            "video_1",
            CancelToken(),
            job_id="parent-link-race",
        )

    assert not (outside_album / "Song.opus").exists()
    assert list(library.rglob(".yubal-replace-*")) or list(
        library.rglob(".yubal-recovery-*")
    )


def test_first_install_staging_swap_cannot_redirect_pipeline_outside(
    tmp_path: Path,
) -> None:
    """The path-only pipeline remains pinned to the private staging directory."""
    library = tmp_path / "library"
    outside = tmp_path / "outside"
    outside.mkdir()
    detached = library / ".yubal-new-detached"

    def swap_staging(_pipeline_root: Path) -> None:
        staging = next(library.glob(".yubal-new-*"))
        staging.rename(detached)
        staging.symlink_to(outside, target_is_directory=True)

    with pytest.raises(TrackDownloadError):
        make_service(
            library,
            CatalogDouble(catalog_track(None)),
            PipelineDouble(on_run=swap_staging),
        ).download("video_1", CancelToken(), job_id="staging-link-race")

    assert not (outside / "Artist" / "Album" / "Song.opus").exists()
    assert detached.is_dir()


def test_replacement_parent_swap_cannot_replace_symlink_target(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Replacement stays on its opened parent when the visible path is redirected."""
    library, catalog, target = existing_track
    album = target.parent
    detached_album = album.with_name("Album-detached")
    outside_album = library.parent / "outside"
    outside_album.mkdir()
    outside_target = outside_album / target.name
    outside_target.write_bytes(b"outside")
    swapped = False

    def swap_parent_before_replace(source: Path, destination: Path) -> None:
        nonlocal swapped
        if not swapped:
            source_after_swap: Path | None = None
            try:
                source_after_swap = detached_album / source.relative_to(album)
            except ValueError:
                pass
            album.rename(detached_album)
            album.symlink_to(outside_album, target_is_directory=True)
            swapped = True
            if source_after_swap is not None:
                source = source_after_swap
        os.replace(source, destination)

    with pytest.raises(TrackRollbackError):
        make_service(
            library,
            catalog,
            PipelineDouble(),
            replacer=swap_parent_before_replace,
        ).redownload(
            "video_1",
            CancelToken(),
            job_id="parent-replace-race",
        )

    assert outside_target.read_bytes() == b"outside"
    assert list(library.rglob(".yubal-replace-*")) or list(
        library.rglob(".yubal-recovery-*")
    )


def test_replacement_staging_swap_cannot_redirect_pipeline_outside(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Replacement extraction writes through its pinned private directory."""
    library, catalog, target = existing_track
    outside = library.parent / "outside"
    outside.mkdir()
    detached = library / ".yubal-recovery-staging-swap"

    def swap_staging(_pipeline_root: Path) -> None:
        staging = next(library.glob(".yubal-replace-*"))
        staging.rename(detached)
        staging.symlink_to(outside, target_is_directory=True)

    with pytest.raises(TrackDownloadError):
        make_service(
            library,
            catalog,
            PipelineDouble(on_run=swap_staging),
        ).redownload("video_1", CancelToken(), job_id="staging-replace-race")

    assert target.read_bytes() == b"original"
    assert not (outside / "Artist" / "Album" / "Song.opus").exists()
    assert detached.is_dir()


def test_replacement_setup_failure_closes_pinned_staging_descriptor(
    existing_track: tuple[Path, CatalogDouble, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every failure after private-directory creation closes and cleans its handle."""
    library, catalog, _target = existing_track
    service = make_service(library, catalog, PipelineDouble())
    real_create = service._files.create_private_directory
    captured: list[int] = []

    def capture_descriptor(parent: Path, prefix: str) -> tuple[Path, int]:
        path, descriptor = real_create(parent, prefix)
        captured.append(descriptor)
        return path, descriptor

    def fail_target_projection(_path: Path) -> str:
        raise TrackDownloadError("target changed during setup")

    monkeypatch.setattr(
        service._files,
        "create_private_directory",
        capture_descriptor,
    )
    monkeypatch.setattr(service, "_library_relative", fail_target_projection)

    with pytest.raises(TrackDownloadError, match="setup"):
        service.redownload("video_1", CancelToken())

    assert len(captured) == 1
    with pytest.raises(OSError):
        os.fstat(captured[0])
    assert not list(library.glob(".yubal-replace-*"))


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
    assert not list(library.glob(".yubal-replace-*"))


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
    assert not list(library.glob(".yubal-replace-*"))


def test_failed_rollback_retains_private_recoverable_original(
    existing_track: tuple[Path, CatalogDouble, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed restore surfaces loudly without deleting the sole original backup."""
    library, catalog, target = existing_track
    catalog.fail_probe = True
    real_replace = os.replace

    def fail_restore(_source: Path, _destination: Path) -> None:
        raise PermissionError("injected restore failure")

    monkeypatch.setattr(
        "yubal_api.services.track_download_service.os.replace",
        fail_restore,
    )
    service = make_service(
        library,
        catalog,
        PipelineDouble(),
        replacer=real_replace,
    )

    with pytest.raises(TrackDownloadError) as raised:
        service.redownload("video_1", CancelToken())

    assert type(raised.value).__name__ == "TrackRollbackError"
    assert str(target) not in str(raised.value)
    recovery_directories = list(library.glob(".yubal-recovery-*"))
    assert len(recovery_directories) == 1
    recovery = recovery_directories[0]
    assert stat.S_IMODE(recovery.stat().st_mode) == 0o700
    backups = list(recovery.glob(".original-backup.*"))
    assert len(backups) == 1
    assert backups[0].read_bytes() == b"original"
    assert stat.S_IMODE(backups[0].stat().st_mode) == 0o600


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
    assert catalog.reconciled == 1


def test_cancellation_during_final_probe_restores_installed_audio(
    existing_track: tuple[Path, CatalogDouble, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation after atomic install still owns and restores the backup."""
    library, catalog, target = existing_track
    lyric = target.with_suffix(".lrc")
    lyric.write_bytes(b"old lyrics")
    token = CancelToken()

    def cancel_after_install(
        _video_id: str,
        installed_audio: Path,
    ) -> TrackRecord:
        assert installed_audio.read_bytes() == b"replacement"
        token.cancel()
        return catalog.record

    monkeypatch.setattr(catalog, "probe_existing", cancel_after_install)

    with pytest.raises(CancellationError):
        make_service(
            library,
            catalog,
            PipelineDouble(lyric_bytes=b"new lyrics"),
        ).redownload(
            "video_1",
            token,
            job_id="cancel-final-probe",
        )

    assert target.read_bytes() == b"original"
    assert lyric.read_bytes() == b"old lyrics"
    assert not list(library.glob(".yubal-replace-*"))
    assert not list(library.glob(".yubal-recovery-*"))


def test_cancellation_of_missing_download_reconciles_transient_catalog_status(
    tmp_path: Path,
) -> None:
    """Cancellation of a first download cannot strand its catalog row as queued."""
    library = tmp_path / "library"
    record = catalog_track(None)
    record.download_status = "queued"
    catalog = CatalogDouble(record)
    token = CancelToken()

    def cancel_after_download(_base_path: Path) -> None:
        token.cancel()

    with pytest.raises(CancellationError):
        make_service(
            library,
            catalog,
            PipelineDouble(on_run=cancel_after_download),
        ).download("video_1", token)

    assert catalog.reconciled == 1
    assert catalog.record.download_status == "unknown"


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


def test_target_swap_after_backup_is_rejected_before_replace(
    existing_track: tuple[Path, CatalogDouble, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The final pre-replace check catches a writer swapping the backed-up path."""
    library, catalog, target = existing_track
    replace_calls: list[tuple[Path, Path]] = []

    def unexpected_replace(source: Path, destination: Path) -> None:
        replace_calls.append((source, destination))

    service = make_service(
        library,
        catalog,
        PipelineDouble(),
        replacer=unexpected_replace,
    )
    original_backup = service._backup_original

    def backup_then_swap(*args: Any, **kwargs: Any) -> Any:
        result = original_backup(*args, **kwargs)
        external = target.parent / "external-after-backup.opus"
        external.write_bytes(b"external-after-backup")
        os.replace(external, target)
        return result

    monkeypatch.setattr(service, "_backup_original", backup_then_swap)

    with pytest.raises(TrackDownloadError, match="changed"):
        service.redownload("video_1", CancelToken())

    assert target.read_bytes() == b"external-after-backup"
    assert replace_calls == []


def test_backup_must_correspond_to_captured_original_before_replace(
    existing_track: tuple[Path, CatalogDouble, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A corrupt or unrelated recovery copy cannot authorize the commit."""
    library, catalog, target = existing_track
    replace_calls: list[tuple[Path, Path]] = []
    service = make_service(
        library,
        catalog,
        PipelineDouble(),
        replacer=lambda source, destination: replace_calls.append(
            (source, destination)
        ),
    )

    def wrong_backup(_target: Path, backup: Path, *_args: Any) -> Any:
        backup.write_bytes(b"not-the-original")
        return None

    monkeypatch.setattr(service, "_backup_original", wrong_backup)

    with pytest.raises(TrackDownloadError, match="backup"):
        service.redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"
    assert replace_calls == []


@pytest.mark.parametrize(
    ("result_track", "video_id_used"),
    [
        (metadata("unrelated"), None),
        (
            metadata("video_1").model_copy(
                update={
                    "source_video_id": "video_1",
                    "atv_video_id": "linked-atv",
                }
            ),
            "unrelated",
        ),
    ],
)
def test_unrelated_pipeline_identity_is_rejected_before_install(
    existing_track: tuple[Path, CatalogDouble, Path],
    result_track: TrackMetadata,
    video_id_used: str | None,
) -> None:
    """Neither extraction nor downloader output may silently switch songs."""
    library, catalog, target = existing_track

    with pytest.raises(TrackDownloadError, match="identity"):
        make_service(
            library,
            catalog,
            PipelineDouble(
                result_track=result_track,
                video_id_used=video_id_used,
            ),
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"


def test_pipeline_result_without_exact_downloaded_video_id_is_rejected(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Missing downloader identity is not evidence that the requested song was used."""
    library, catalog, target = existing_track

    with pytest.raises(TrackDownloadError, match="identity"):
        make_service(
            library,
            catalog,
            PipelineDouble(video_id_used=None),
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"


def test_linked_pipeline_identity_is_accepted(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A legitimate source/OMV/ATV mapping may report the linked downloaded ID."""
    library, catalog, target = existing_track
    linked = metadata("video_1").model_copy(
        update={
            "source_video_id": "video_1",
            "omv_video_id": "linked-omv",
            "atv_video_id": "linked-atv",
        }
    )

    result = make_service(
        library,
        catalog,
        PipelineDouble(
            result_track=linked,
            video_id_used="video_1",
        ),
    ).redownload("video_1", CancelToken())

    assert result.replaced is True
    assert target.read_bytes() == b"replacement"


def test_replacement_installs_new_lyric_sidecar_atomically(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A newly emitted lyric sidecar follows the verified audio into the library."""
    library, catalog, target = existing_track

    make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    ).redownload("video_1", CancelToken())

    assert target.with_suffix(".lrc").read_bytes() == b"new lyrics"


def test_replacement_updates_stale_lyric_but_retains_it_when_none_is_emitted(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """New lyrics replace old lyrics, while an audio-only run leaves them untouched."""
    library, catalog, target = existing_track
    lyric = target.with_suffix(".lrc")
    lyric.write_bytes(b"stale lyrics")

    make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"fresh lyrics"),
    ).redownload("video_1", CancelToken())
    assert lyric.read_bytes() == b"fresh lyrics"

    make_service(
        library,
        catalog,
        PipelineDouble(),
    ).redownload("video_1", CancelToken())
    assert lyric.read_bytes() == b"fresh lyrics"


def test_abort_restores_original_audio_lyric_bytes_and_modes(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """An uncommitted install restores the complete original media pair."""
    library, catalog, target = existing_track
    target.chmod(0o640)
    lyric = target.with_suffix(".lrc")
    lyric.write_bytes(b"old lyrics")
    lyric.chmod(0o644)

    outcome = make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    ).redownload("video_1", CancelToken(), job_id="mode-job")
    outcome.abort()

    assert target.read_bytes() == b"original"
    assert stat.S_IMODE(target.stat().st_mode) == 0o640
    assert lyric.read_bytes() == b"old lyrics"
    assert stat.S_IMODE(lyric.stat().st_mode) == 0o644
    assert not list(library.glob(".yubal-replace-*"))


@pytest.mark.parametrize("external_change", ["audio", "lyrics"])
def test_abort_never_clobbers_external_post_install_writer(
    existing_track: tuple[Path, CatalogDouble, Path],
    external_change: str,
) -> None:
    """Either changed installed file makes the coordinated rollback fail closed."""
    library, catalog, target = existing_track
    lyric = target.with_suffix(".lrc")
    lyric.write_bytes(b"old lyrics")
    outcome = make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    ).redownload("video_1", CancelToken(), job_id=f"external-{external_change}")

    changed = target if external_change == "audio" else lyric
    changed.write_bytes(f"external {external_change}".encode())

    with pytest.raises(TrackRollbackError, match="recovery"):
        outcome.abort()

    assert changed.read_bytes() == f"external {external_change}".encode()
    if external_change == "audio":
        assert lyric.read_bytes() == b"new lyrics"
    else:
        assert target.read_bytes() == b"replacement"
    recovery_directories = list(library.glob(".yubal-recovery-*"))
    assert len(recovery_directories) == 1
    assert stat.S_IMODE(recovery_directories[0].stat().st_mode) == 0o700
    assert all(
        stat.S_IMODE(backup.stat().st_mode) == 0o600
        for backup in recovery_directories[0].glob(".*backup.*")
    )


@pytest.mark.parametrize(
    ("job_status", "expected_audio", "expected_lyric"),
    [
        (JobStatus.PENDING, b"original", b"old lyrics"),
        (JobStatus.FAILED, b"original", b"old lyrics"),
        (JobStatus.CANCELLED, b"original", b"old lyrics"),
        (JobStatus.COMPLETED, b"replacement", b"new lyrics"),
    ],
)
def test_startup_resolves_crash_surviving_track_transaction(
    existing_track: tuple[Path, CatalogDouble, Path],
    job_status: JobStatus,
    expected_audio: bytes,
    expected_lyric: bytes,
) -> None:
    """Restart uses the owning durable job state to commit or abort safely."""
    library, catalog, target = existing_track
    lyric = target.with_suffix(".lrc")
    lyric.write_bytes(b"old lyrics")
    service = make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    )
    service.redownload("video_1", CancelToken(), job_id="crashed-job")
    assert list(library.glob(".yubal-replace-*"))

    restarted = make_service(library, catalog, PipelineDouble())
    restarted.recover_transactions({"crashed-job": (job_status, "video_1", True)})

    assert target.read_bytes() == expected_audio
    assert lyric.read_bytes() == expected_lyric
    assert not list(library.glob(".yubal-replace-*"))
    assert not list(library.glob(".yubal-recovery-*"))
    if job_status is JobStatus.PENDING:
        assert catalog.restored_intents == []


def test_startup_discards_manifestless_preinstall_directory(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A crash immediately after private mkdir cannot brick every restart."""
    library, catalog, target = existing_track
    transaction = target.parent / ".yubal-replace-preinstall"
    transaction.mkdir(mode=0o700)
    (transaction / ".transaction.json.interrupted.tmp").write_bytes(b"")

    make_service(library, catalog, PipelineDouble()).recover_transactions({})

    assert not transaction.exists()
    assert target.read_bytes() == b"original"


def test_startup_finishes_partially_cleaned_successful_rollback(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Restored media no longer depends on backups deleted during cleanup."""
    library, catalog, target = existing_track
    service = make_service(library, catalog, PipelineDouble())
    service.redownload("video_1", CancelToken(), job_id="cleanup-crash")
    transaction_path = next(library.glob(".yubal-replace-*"))
    transaction = service._load_transaction(transaction_path)
    service._abort_transaction(transaction_path, transaction)
    for backup in transaction_path.glob(".*backup.*"):
        backup.unlink()

    make_service(library, catalog, PipelineDouble()).recover_transactions(
        {"cleanup-crash": (JobStatus.CANCELLED, "video_1", True)}
    )

    assert target.read_bytes() == b"original"
    assert not transaction_path.exists()


def test_startup_discards_resolved_cleanup_tombstone(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A crash during recursive deletion cannot strand a resolved transaction."""
    library, catalog, target = existing_track
    tombstone = target.parent / ".yubal-resolved-interrupted"
    tombstone.mkdir(mode=0o700)
    (tombstone / ".original-backup.opus").write_bytes(b"partial")

    make_service(library, catalog, PipelineDouble()).recover_transactions({})

    assert not tombstone.exists()
    assert target.read_bytes() == b"original"


def test_resolved_cleanup_refuses_cross_device_descendant(
    existing_track: tuple[Path, CatalogDouble, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recursive cleanup retains a tombstone rather than crossing a mount boundary."""
    library, catalog, _target = existing_track
    tombstone = library / ".yubal-resolved-cross-device"
    foreign = tombstone / "foreign"
    foreign.mkdir(parents=True)
    payload = foreign / "outside-owned.opus"
    payload.write_bytes(b"outside")
    real_stat = os.stat

    def report_foreign_device(
        path: str | bytes | os.PathLike[str] | os.PathLike[bytes],
        *args: Any,
        **kwargs: Any,
    ) -> os.stat_result:
        details = real_stat(path, *args, **kwargs)
        if path == "foreign" and kwargs.get("dir_fd") is not None:
            fields = list(details)
            fields[2] = details.st_dev + 1
            return os.stat_result(fields)
        return details

    monkeypatch.setattr(
        "yubal_api.services.rooted_filesystem.os.stat",
        report_foreign_device,
    )

    make_service(library, catalog, PipelineDouble()).recover_transactions({})

    assert payload.read_bytes() == b"outside"
    assert tombstone.exists()


@pytest.mark.parametrize(
    ("job_status", "installed"),
    [
        (JobStatus.PENDING, False),
        (JobStatus.COMPLETED, True),
    ],
)
def test_startup_resolves_crash_surviving_first_install(
    tmp_path: Path,
    job_status: JobStatus,
    installed: bool,
) -> None:
    """First downloads obey the same durable job commit/abort boundary."""
    library = tmp_path / "library"
    catalog = CatalogDouble(catalog_track(None))
    make_service(
        library,
        catalog,
        PipelineDouble(lyric_bytes=b"new lyrics"),
    ).download("video_1", CancelToken(), job_id="new-crash")
    target = library / "Artist" / "Album" / "Song.opus"

    make_service(library, catalog, PipelineDouble()).recover_transactions(
        {"new-crash": (job_status, "video_1", False)}
    )

    assert target.exists() is installed
    assert target.with_suffix(".lrc").exists() is installed
    assert not list(library.glob(".yubal-replace-*"))
    assert not list(library.glob(".yubal-recovery-*"))
    if job_status is JobStatus.PENDING:
        assert catalog.restored_intents == []


def test_startup_rejects_manifest_target_outside_library(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Tampered recovery metadata cannot redirect a restart write outside data."""
    library, catalog, _target = existing_track
    outside = library.parent / "outside.opus"
    outside.write_bytes(b"outside")
    service = make_service(library, catalog, PipelineDouble())
    service.redownload("video_1", CancelToken(), job_id="tampered-job")
    transaction = next(library.rglob(".yubal-replace-*"))
    manifest = transaction / "transaction.json"
    payload = json.loads(manifest.read_text())
    payload["target"] = "../outside.opus"
    manifest.write_text(json.dumps(payload))

    restarted = make_service(library, catalog, PipelineDouble())
    with pytest.raises(TrackRollbackError):
        restarted.recover_transactions(
            {"tampered-job": (JobStatus.CANCELLED, "video_1", True)}
        )

    assert outside.read_bytes() == b"outside"
    assert transaction.exists()


@pytest.mark.parametrize(
    ("job_status", "expected_audio"),
    [
        (JobStatus.CANCELLED, b"original"),
        (JobStatus.COMPLETED, b"replacement"),
    ],
)
def test_startup_recovers_crash_between_install_and_manifest_update(
    existing_track: tuple[Path, CatalogDouble, Path],
    job_status: JobStatus,
    expected_audio: bytes,
) -> None:
    """Prepared candidate identities cover the post-rename crash window."""
    library, catalog, target = existing_track
    service = make_service(library, catalog, PipelineDouble())
    service.redownload("video_1", CancelToken(), job_id="rename-crash")
    transaction = next(library.rglob(".yubal-replace-*"))
    manifest = transaction / "transaction.json"
    payload = json.loads(manifest.read_text())
    payload["phase"] = "prepared"
    payload["installed_audio"] = None
    payload["installed_lyric"] = None
    manifest.write_text(json.dumps(payload))

    make_service(library, catalog, PipelineDouble()).recover_transactions(
        {"rename-crash": (job_status, "video_1", True)}
    )

    assert target.read_bytes() == expected_audio
    assert not list(library.glob(".yubal-replace-*"))
    assert not list(library.glob(".yubal-recovery-*"))


def test_startup_retains_manifest_owned_by_different_track_job(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """A durable job ID cannot authorize a manifest for another video."""
    library, catalog, target = existing_track
    make_service(library, catalog, PipelineDouble()).redownload(
        "video_1",
        CancelToken(),
        job_id="mismatched-owner",
    )

    with pytest.raises(TrackRollbackError):
        make_service(library, catalog, PipelineDouble()).recover_transactions(
            {"mismatched-owner": (JobStatus.COMPLETED, "other-video", True)}
        )

    assert target.read_bytes() == b"replacement"
    assert not list(library.glob(".yubal-replace-*"))
    assert len(list(library.glob(".yubal-recovery-*"))) == 1


def test_retaining_recovery_never_follows_unrecognized_backup_symlink(
    existing_track: tuple[Path, CatalogDouble, Path],
) -> None:
    """Recovery normalization cannot chmod a symlink target outside its directory."""
    library, catalog, target = existing_track
    outside = library.parent / "outside-secret"
    outside.write_bytes(b"secret")
    outside.chmod(0o644)
    outcome = make_service(library, catalog, PipelineDouble()).redownload(
        "video_1",
        CancelToken(),
        job_id="symlink-retain",
    )
    transaction = next(library.glob(".yubal-replace-*"))
    (transaction / ".evil-backup.txt").symlink_to(outside)
    target.write_bytes(b"external")

    with pytest.raises(TrackRollbackError):
        outcome.abort()

    assert stat.S_IMODE(outside.stat().st_mode) == 0o644
    assert outside.read_bytes() == b"secret"


@pytest.mark.parametrize("had_original_lyric", [False, True])
def test_post_install_failure_rolls_back_audio_and_lyric_sidecar(
    existing_track: tuple[Path, CatalogDouble, Path],
    had_original_lyric: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Catalog failure restores the coordinated pre-replacement media pair."""
    library, catalog, target = existing_track
    lyric = target.with_suffix(".lrc")
    if had_original_lyric:
        lyric.write_bytes(b"old lyrics")

    def fail_after_coordinated_install(
        _video_id: str,
        installed_audio: Path,
    ) -> TrackRecord:
        assert installed_audio.read_bytes() == b"replacement"
        assert lyric.read_bytes() == b"new lyrics"
        raise OSError("catalog persistence unavailable")

    monkeypatch.setattr(catalog, "probe_existing", fail_after_coordinated_install)

    with pytest.raises(OSError, match="catalog persistence"):
        make_service(
            library,
            catalog,
            PipelineDouble(lyric_bytes=b"new lyrics"),
        ).redownload("video_1", CancelToken())

    assert target.read_bytes() == b"original"
    if had_original_lyric:
        assert lyric.read_bytes() == b"old lyrics"
    else:
        assert not lyric.exists()


def test_invalid_persisted_path_is_recorded_failed_not_left_transient(
    tmp_path: Path,
) -> None:
    """Hostile path validation executes inside failure-state reconciliation."""
    library = tmp_path / "library"
    library.mkdir()
    record = catalog_track("../escape.opus")
    record.download_status = "replacing"
    catalog = CatalogDouble(record)

    with pytest.raises(TrackDownloadError, match="path"):
        make_service(library, catalog, PipelineDouble()).redownload(
            "video_1", CancelToken()
        )

    assert catalog.record.download_status == "failed"
    assert len(catalog.failure_messages) == 1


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
