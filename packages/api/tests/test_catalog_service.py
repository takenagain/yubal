"""Catalog ingestion tests for completed playlist extraction and local audio."""

import sys
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID

import pytest
from sqlalchemy.engine import Engine
from yubal.config import DownloadConfig, PlaylistDownloadConfig
from yubal.models.enums import DownloadStatus, SkipReason, VideoType
from yubal.models.progress import ExtractProgress
from yubal.models.results import DownloadResult
from yubal.models.track import PlaylistInfo, TrackMetadata
from yubal.services.playlist_download_service import PlaylistDownloadService
from yubal_api.db.subscription import Subscription, SubscriptionType
from yubal_api.db.subscription_repository import SubscriptionRepository
from yubal_api.db.track_repository import TrackRepository
from yubal_api.services.catalog_service import (
    AudioProperties,
    CatalogService,
    library_relative,
)

SUBSCRIPTION_ID = UUID("00000000-0000-0000-0000-000000000101")


def metadata(
    source_video_id: str,
    *,
    atv_video_id: str | None = None,
    omv_video_id: str | None = None,
    title: str = "Song",
) -> TrackMetadata:
    """Build source metadata with deliberately distinct candidate video IDs."""
    return TrackMetadata(
        source_video_id=source_video_id,
        atv_video_id=atv_video_id,
        omv_video_id=omv_video_id,
        title=title,
        artists=["Artist One", "Artist Two"],
        album="Album",
        album_artists=["Album Artist"],
        year="2024",
        cover_url="https://example.test/cover.jpg",
        duration_seconds=241,
        video_type=VideoType.ATV,
    )


@pytest.fixture
def catalog_repository(engine: Engine) -> TrackRepository:
    """Create a real catalog repository with one valid subscription parent."""
    SubscriptionRepository(engine).create(
        Subscription(
            id=SUBSCRIPTION_ID,
            type=SubscriptionType.PLAYLIST,
            url="https://music.youtube.com/playlist?list=catalog",
            name="Catalog playlist",
        )
    )
    return TrackRepository(engine)


@pytest.fixture
def make_catalog_service(
    catalog_repository: TrackRepository, tmp_path: Path
) -> Callable[[Callable[[Path], AudioProperties]], CatalogService]:
    """Build the service with a narrow in-process audio probe double."""
    base_path = tmp_path / "library"
    base_path.mkdir()

    def make(probe: Callable[[Path], AudioProperties]) -> CatalogService:
        return CatalogService(catalog_repository, base_path, audio_prober=probe)

    return make


def measured_audio(_path: Path) -> AudioProperties:
    """Return hand-written measurements, avoiding media tooling in unit tests."""
    return AudioProperties(
        codec="opus", bitrate_kbps=192.4, sample_rate_hz=48_000, channels=2
    )


def test_replace_membership_uses_canonical_download_id_and_positions(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
) -> None:
    """ATV IDs, not source IDs, are catalog keys while duplicate occurrences remain."""
    service = make_catalog_service(measured_audio)
    extracted = [
        metadata("source-1", omv_video_id="omv-1", atv_video_id="atv-1"),
        metadata("source-2", omv_video_id="omv-2"),
        metadata("source-1", omv_video_id="omv-1", atv_video_id="atv-1"),
    ]

    service.replace_membership(SUBSCRIPTION_ID, extracted)

    rows = service.list_membership(SUBSCRIPTION_ID)
    assert [(row.position, row.video_id) for row in rows.items] == [
        (1, "atv-1"),
        (2, "omv-2"),
        (3, "atv-1"),
    ]
    assert (
        rows.items[0].title,
        rows.items[0].artist,
        rows.items[0].album,
        rows.items[0].album_artist,
        rows.items[0].year,
        rows.items[0].duration_seconds,
        rows.items[0].thumbnail_url,
    ) == (
        "Song",
        "Artist One / Artist Two",
        "Album",
        "Album Artist",
        2024,
        241,
        "https://example.test/cover.jpg",
    )


def test_success_and_skip_existing_record_relative_path_and_quality(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    tmp_path: Path,
) -> None:
    """Saved and verified existing files both become measured downloaded rows."""
    service = make_catalog_service(measured_audio)
    track = metadata("source", atv_video_id="canonical")
    service.replace_membership(SUBSCRIPTION_ID, [track])
    output = tmp_path / "library" / "Artist" / "Song.opus"
    output.parent.mkdir()
    output.touch()

    service.record_result(
        DownloadResult(track=track, status=DownloadStatus.SUCCESS, output_path=output)
    )
    service.record_result(
        DownloadResult(
            track=track,
            status=DownloadStatus.SKIPPED,
            skip_reason=SkipReason.FILE_EXISTS,
            output_path=output,
        )
    )

    recorded = service.get("canonical")
    assert recorded is not None
    assert (
        recorded.download_status,
        recorded.output_path,
        recorded.codec,
        recorded.bitrate_kbps,
        recorded.sample_rate_hz,
        recorded.channels,
    ) == ("downloaded", "Artist/Song.opus", "opus", 192.4, 48_000, 2)


def test_metadata_only_existing_file_callback_records_path_and_quality(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Core local matching reaches the API catalog's final path/quality boundary."""
    service = make_catalog_service(measured_audio)
    track = metadata("source", atv_video_id="canonical").model_copy(
        update={"track_number": 1}
    )
    playlist = PlaylistInfo(playlist_id="catalog", title="Catalog")
    output = tmp_path / "library" / "Album Artist" / "2024 - Album" / "01 - Song.opus"
    output.parent.mkdir(parents=True)
    output.write_bytes(b"fixture audio")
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
                        playlist_info=playlist,
                    )
                ]
            )
        )
    )

    class UnexpectedService:
        def __init__(self, *_args: object, **_kwargs: object) -> None:
            raise AssertionError("catalog matching constructed a media service")

    for dependency in (
        "DownloadService",
        "PlaylistArtifactsService",
        "ReplayGainService",
    ):
        monkeypatch.setattr(
            f"yubal.services.playlist_download_service.{dependency}",
            UnexpectedService,
        )

    def record_result(result: DownloadResult) -> None:
        service.record_result(result)

    pipeline = PlaylistDownloadService(
        config=PlaylistDownloadConfig(
            download=DownloadConfig(base_path=tmp_path / "library"),
            metadata_only=True,
        ),
        client=MagicMock(),
        extractor=extractor,
        on_extracted=lambda tracks: service.replace_membership(SUBSCRIPTION_ID, tracks),
        on_result=record_result,
    )

    list(pipeline.download_playlist("https://music.youtube.com/playlist?list=catalog"))

    recorded = service.get("canonical")
    assert recorded is not None
    assert (
        recorded.download_status,
        recorded.output_path,
        recorded.codec,
        recorded.bitrate_kbps,
    ) == (
        "downloaded",
        "Album Artist/2024 - Album/01 - Song.opus",
        "opus",
        192.4,
    )


def test_failed_result_uses_canonical_id_and_preserves_previous_audio_facts(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    tmp_path: Path,
) -> None:
    """A retry failure updates only bounded display-safe error facts for the ATV row."""
    service = make_catalog_service(measured_audio)
    track = metadata("source", atv_video_id="canonical")
    service.replace_membership(SUBSCRIPTION_ID, [track])
    output = tmp_path / "library" / "Song.opus"
    output.touch()
    service.record_result(
        DownloadResult(track=track, status=DownloadStatus.SUCCESS, output_path=output)
    )

    service.record_result(
        DownloadResult(
            track=track,
            status=DownloadStatus.FAILED,
            error=(
                "network token=secret cookie:abc authorization=Bearer xyz\n"
                "Authorization: Basic basic-credential\n"
                "Cookie: SID=sid-secret; SAPISID=sapisid-secret\n" + "x" * 1_000
            ),
        )
    )

    recorded = service.get("canonical")
    assert recorded is not None
    assert recorded.download_status == "failed"
    assert recorded.output_path == "Song.opus"
    assert recorded.codec == "opus"
    assert recorded.last_error is not None
    assert "secret" not in recorded.last_error
    assert "abc" not in recorded.last_error
    assert "xyz" not in recorded.last_error
    assert "basic-credential" not in recorded.last_error
    assert "sid-secret" not in recorded.last_error
    assert "sapisid-secret" not in recorded.last_error
    assert "\n" not in recorded.last_error
    assert len(recorded.last_error) <= 500


@pytest.mark.parametrize(
    ("header", "secrets"),
    [
        ("Authorization: Basic basic-secret", ("basic-secret",)),
        ("Authorization: Bearer bearer-secret", ("bearer-secret",)),
        ("Authorization=Basic equals-secret", ("equals-secret",)),
        (
            "Cookie: SID=sid-secret; SAPISID=sapisid-secret",
            ("sid-secret", "sapisid-secret"),
        ),
    ],
)
def test_failure_redaction_removes_header_credentials_but_keeps_next_line_context(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    header: str,
    secrets: tuple[str, ...],
) -> None:
    """Sanitized errors preserve useful diagnostics after a credential-bearing line."""
    service = make_catalog_service(measured_audio)
    track = metadata("source", atv_video_id="canonical")
    service.replace_membership(SUBSCRIPTION_ID, [track])

    service.record_result(
        DownloadResult(
            track=track,
            status=DownloadStatus.FAILED,
            error=f"HTTP 401\n{header}\nrequest_id=abc",
        )
    )

    recorded = service.get("canonical")
    assert recorded is not None
    assert recorded.last_error is not None
    assert "request_id=abc" in recorded.last_error
    assert all(secret not in recorded.last_error for secret in secrets)


def test_other_result_without_path_does_not_invent_a_download(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
) -> None:
    """A skip unrelated to an existing output must leave catalog state untouched."""
    service = make_catalog_service(measured_audio)
    track = metadata("source", atv_video_id="canonical")
    service.replace_membership(SUBSCRIPTION_ID, [track])

    service.record_result(
        DownloadResult(
            track=track,
            status=DownloadStatus.SKIPPED,
            skip_reason=SkipReason.UGC,
        )
    )

    recorded = service.get("canonical")
    assert recorded is not None
    assert (recorded.download_status, recorded.output_path) == ("unknown", None)


def test_probe_failure_keeps_successful_path_with_unknown_quality(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    tmp_path: Path,
) -> None:
    """A corrupt local file cannot fail an otherwise completed download."""

    def failing_probe(_path: Path) -> AudioProperties:
        raise ValueError("unsupported fixture")

    service = make_catalog_service(failing_probe)
    track = metadata("source", atv_video_id="canonical")
    service.replace_membership(SUBSCRIPTION_ID, [track])
    output = tmp_path / "library" / "Song.opus"
    output.touch()

    service.record_result(
        DownloadResult(track=track, status=DownloadStatus.SUCCESS, output_path=output)
    )
    recorded = service.probe_existing("canonical", output)

    assert recorded.output_path == "Song.opus"
    assert recorded.download_status == "downloaded"
    assert (
        recorded.codec,
        recorded.bitrate_kbps,
        recorded.sample_rate_hz,
        recorded.channels,
    ) == (None, None, None, None)


@pytest.mark.parametrize(
    ("output_path", "create_file", "expected_status"),
    [
        ("Artist/missing.opus", False, "queued"),
        ("Artist/present.opus", True, "replacing"),
    ],
)
def test_restore_replacement_intent_uses_trusted_current_file_availability(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    catalog_repository: TrackRepository,
    tmp_path: Path,
    output_path: str,
    create_file: bool,
    expected_status: str,
) -> None:
    """A stale persisted path cannot turn recovered work into a replacement."""
    service = make_catalog_service(measured_audio)
    service.replace_membership(
        SUBSCRIPTION_ID,
        [metadata("source", atv_video_id="canonical")],
    )
    catalog_repository.update_download_result(
        "canonical",
        status="downloaded",
        output_path=output_path,
        last_error="stale transient error",
    )
    if create_file:
        output = tmp_path / "library" / output_path
        output.parent.mkdir(parents=True)
        output.write_bytes(b"audio")

    restored = service.restore_intent("canonical", replace_existing=True)

    assert restored.download_status == expected_status
    assert restored.last_error is None


@pytest.mark.parametrize(
    ("output_path", "create_file", "expected_status"),
    [
        (None, False, "unknown"),
        ("Artist/missing.opus", False, "missing"),
        ("Artist/present.opus", True, "downloaded"),
    ],
)
def test_reconcile_transient_status_from_trusted_current_filesystem(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    catalog_repository: TrackRepository,
    tmp_path: Path,
    output_path: str | None,
    create_file: bool,
    expected_status: str,
) -> None:
    """Cancellation derives stable state from local facts, not queue intent."""
    service = make_catalog_service(measured_audio)
    service.replace_membership(
        SUBSCRIPTION_ID,
        [metadata("source", atv_video_id="canonical")],
    )
    catalog_repository.update_download_result(
        "canonical",
        status="replacing" if output_path else "queued",
        output_path=output_path,
        last_error="stale transient error",
    )
    if create_file:
        assert output_path is not None
        output = tmp_path / "library" / output_path
        output.parent.mkdir(parents=True)
        output.write_bytes(b"audio")

    reconciled = service.reconcile("canonical")

    assert reconciled.download_status == expected_status
    assert reconciled.last_error is None
    if expected_status == "downloaded":
        assert reconciled.codec == "opus"
        assert reconciled.bitrate_kbps == 192.4


@pytest.mark.parametrize("kind", ["missing", "directory"])
def test_probe_existing_rejects_non_files_without_losing_prior_catalog_facts(
    make_catalog_service: Callable[[Callable[[Path], AudioProperties]], CatalogService],
    tmp_path: Path,
    kind: str,
) -> None:
    """A vanished FILE_EXISTS target must not create a false downloaded row."""
    service = make_catalog_service(measured_audio)
    track = metadata("source", atv_video_id="canonical")
    service.replace_membership(SUBSCRIPTION_ID, [track])
    previous = tmp_path / "library" / "good.opus"
    previous.touch()
    service.record_result(
        DownloadResult(track=track, status=DownloadStatus.SUCCESS, output_path=previous)
    )
    invalid = tmp_path / "library" / "missing.opus"
    if kind == "directory":
        invalid.mkdir()

    with pytest.raises(ValueError, match="regular file"):
        service.probe_existing("canonical", invalid)

    recorded = service.get("canonical")
    assert recorded is not None
    assert (recorded.output_path, recorded.codec, recorded.download_status) == (
        "good.opus",
        "opus",
        "downloaded",
    )


def test_library_relative_rejects_outside_and_symlink_escape(tmp_path: Path) -> None:
    """Resolved containment blocks direct traversal and symlink escapes."""
    library = tmp_path / "library"
    outside = tmp_path / "outside"
    library.mkdir()
    outside.mkdir()
    escaped_link = library / "escaped"
    escaped_link.symlink_to(outside, target_is_directory=True)

    with pytest.raises(ValueError, match="outside"):
        library_relative(library, outside / "song.opus")
    with pytest.raises(ValueError, match="outside"):
        library_relative(library, escaped_link / "song.opus")


@pytest.mark.parametrize(
    ("bitrate_bps", "expected_kbps"), [(192_400, 192.4), (8_000, 8.0)]
)
def test_production_probe_normalizes_mediafile_bitrate_from_bps(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    bitrate_bps: int,
    expected_kbps: float,
) -> None:
    """MediaFile bitrates are always bits-per-second, including low values."""
    path = tmp_path / "song.opus"
    path.touch()
    media = SimpleNamespace(
        format="Opus", bitrate=bitrate_bps, samplerate=48_000, channels=2
    )
    monkeypatch.setitem(
        sys.modules, "mediafile", SimpleNamespace(MediaFile=lambda _path: media)
    )

    from yubal_api.services.catalog_service import probe_audio

    assert probe_audio(path) == AudioProperties("opus", expected_kbps, 48_000, 2)
