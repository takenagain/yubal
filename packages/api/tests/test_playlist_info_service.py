"""Tests for PlaylistInfoService."""

from unittest.mock import MagicMock

from yubal_api.services.playlist_info_service import PlaylistInfoService


def test_subscription_metadata_limits_playlist_fetch() -> None:
    """Subscription creation must not enumerate an unbounded playlist."""
    service = PlaylistInfoService()
    client = MagicMock()
    client.get_playlist.return_value = MagicMock(
        title="Generated Mix",
        thumbnails=[MagicMock(url="https://example.com/cover.jpg")],
    )
    service._client = client

    metadata = service.get_playlist_metadata(
        "https://music.youtube.com/playlist?list=RDgenerated"
    )

    assert metadata.title == "Generated Mix"
    assert metadata.thumbnail_url == "https://example.com/cover.jpg"
    client.get_playlist.assert_called_once_with("RDgenerated", limit=1)
