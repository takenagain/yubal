"""Configuration for yubal."""

from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path


class AudioCodec(StrEnum):
    """Supported audio output codecs."""

    OPUS = "opus"
    MP3 = "mp3"
    M4A = "m4a"


@dataclass(frozen=True)
class APIConfig:
    """YouTube Music API configuration.

    Attributes:
        search_limit: Maximum number of search results to return.
        ignore_spelling: Whether to ignore spelling in search queries.
        request_sleep_min_seconds: Minimum randomized delay before API requests.
        request_sleep_max_seconds: Maximum randomized delay before API requests.
        request_timeout_seconds: Timeout for each API request.
        max_retries: Retry count for transient API failures.
        retry_backoff_base_seconds: Initial transient-error retry delay.
        retry_backoff_max_seconds: Maximum transient-error retry delay.
    """

    search_limit: int = 1
    ignore_spelling: bool = True
    request_sleep_min_seconds: float = 0.0
    request_sleep_max_seconds: float = 0.0
    request_timeout_seconds: float = 30.0
    max_retries: int = 3
    retry_backoff_base_seconds: float = 1.0
    retry_backoff_max_seconds: float = 30.0


@dataclass(frozen=True)
class DownloadConfig:
    """Download service configuration.

    Attributes:
        base_path: Base directory for downloaded files.
        codec: Audio codec for output files.
        quality: Audio quality (0 = best, 10 = worst). Only applies to lossy codecs.
        quiet: Suppress yt-dlp output.
        fetch_lyrics: Whether to fetch lyrics from lrclib.net.
        ytmusic_lyrics_fallback: When fetch_lyrics is enabled, fall back to
            YouTube Music's lyrics if lrclib.net has no match.
        ascii_filenames: Transliterate unicode to ASCII in filenames.
        request_sleep_seconds: Delay between yt-dlp metadata requests.
        download_sleep_min_seconds: Minimum randomized delay before a download.
        download_sleep_max_seconds: Maximum randomized delay before a download.
        max_retries: Number of retries for transient download failures.
        retry_backoff_base_seconds: Initial transient-error retry delay.
        retry_backoff_max_seconds: Maximum transient-error retry delay.
        strict_postprocessing: Propagate tagging and enabled normalization failures.
            Reserved for safe staging/replacement; normal downloads remain best effort.
    """

    base_path: Path
    codec: AudioCodec = AudioCodec.OPUS
    quality: int = 0
    quiet: bool = True
    fetch_lyrics: bool = True
    ytmusic_lyrics_fallback: bool = True
    ascii_filenames: bool = False
    download_ugc: bool = False
    request_sleep_seconds: float = 0.0
    download_sleep_min_seconds: float = 0.0
    download_sleep_max_seconds: float = 0.0
    max_retries: int = 3
    retry_backoff_base_seconds: float = 1.0
    retry_backoff_max_seconds: float = 30.0
    strict_postprocessing: bool = False


@dataclass(frozen=True)
class PlaylistDownloadConfig:
    """Playlist download service configuration.

    Combines download settings with playlist-specific options.

    Attributes:
        download: Download configuration for tracks.
        generate_m3u: Whether to generate M3U playlist file.
        save_cover: Whether to save playlist cover image.
        skip_album_m3u: Skip M3U generation for album playlists.
        max_items: Maximum number of tracks to download.
        apply_replaygain: Whether to apply ReplayGain tags using rsgain.
        cache_path: Directory for extraction cache. None disables caching.
        no_cache: Ignore existing metadata caches and refresh them from upstream.
        metadata_only: Extract and report playlist metadata without media work.
    """

    download: DownloadConfig
    generate_m3u: bool = True
    save_cover: bool = True
    skip_album_m3u: bool = True
    max_items: int | None = None
    apply_replaygain: bool = True
    cache_path: Path | None = None
    no_cache: bool = False
    metadata_only: bool = False
    api: APIConfig = field(default_factory=APIConfig)
