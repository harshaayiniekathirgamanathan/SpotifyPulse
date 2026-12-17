"""Spotify track search (extraction) and track parsing.

Extraction and parsing are deliberately separate:
- search_tracks() returns Spotify's JSON responses exactly as received
  (for the MinIO Bronze layer later).
- parse_track() / parse_tracks() turn raw track objects into flat records
  (for the Silver layer later). They never modify the raw data.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from spotifypulse.spotify_client import SpotifyClient

SEARCH_PATH = "/search"

# Spotify search returns at most 10 items per request (February 2026 limit).
MAX_PAGE_SIZE = 10

# Spotify search cannot page beyond this many results for one query.
MAX_SEARCH_RESULTS = 1000


@dataclass(frozen=True)
class TrackSearchResult:
    """Raw output of one track search, preserved for the Bronze layer."""

    query: str
    market: str | None
    extracted_at: str  # UTC, ISO 8601
    raw_responses: list[dict[str, Any]]  # one per API request, unmodified

    @property
    def items(self) -> list[dict[str, Any]]:
        """Raw track objects across all pages (references, not copies)."""
        return [
            item
            for response in self.raw_responses
            for item in (response.get("tracks") or {}).get("items") or []
            if item
        ]


def search_tracks(
    client: SpotifyClient,
    query: str,
    max_results: int = 10,
    page_size: int = MAX_PAGE_SIZE,
    market: str | None = None,
) -> TrackSearchResult:
    """Search Spotify tracks, paging until max_results tracks are collected.

    max_results is the total number of tracks to collect. Each request asks
    for at most page_size (max 10) tracks. Paging stops early when Spotify
    has no more results.
    """
    if not query.strip():
        raise ValueError("query must not be empty.")
    if not 1 <= max_results <= MAX_SEARCH_RESULTS:
        raise ValueError(f"max_results must be between 1 and {MAX_SEARCH_RESULTS}.")
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"page_size must be between 1 and {MAX_PAGE_SIZE}.")

    extracted_at = datetime.now(timezone.utc).isoformat()
    raw_responses: list[dict[str, Any]] = []
    collected = 0
    offset = 0

    while collected < max_results:
        params: dict[str, Any] = {
            "q": query,
            "type": "track",
            "limit": min(page_size, max_results - collected),
            "offset": offset,
        }
        if market:
            params["market"] = market

        response = client.get(SEARCH_PATH, params=params)
        raw_responses.append(response)

        page = response.get("tracks") or {}
        page_items = page.get("items") or []
        if not page_items:
            break

        offset += len(page_items)
        collected += sum(1 for item in page_items if item)
        if not page.get("next"):
            break

    return TrackSearchResult(
        query=query,
        market=market,
        extracted_at=extracted_at,
        raw_responses=raw_responses,
    )


def parse_track(item: dict[str, Any]) -> dict[str, Any]:
    """Flatten one raw Spotify track object. Missing fields become None."""
    album = item.get("album") or {}
    artists = item.get("artists") or []
    return {
        "track_id": item.get("id"),
        "track_name": item.get("name"),
        "artist_ids": [artist.get("id") for artist in artists],
        "artist_names": [artist.get("name") for artist in artists],
        "album_id": album.get("id"),
        "album_name": album.get("name"),
        "release_date": album.get("release_date"),
        "release_date_precision": album.get("release_date_precision"),
        "duration_ms": item.get("duration_ms"),
        "explicit": item.get("explicit"),
        "isrc": (item.get("external_ids") or {}).get("isrc"),
        "spotify_url": (item.get("external_urls") or {}).get("spotify"),
    }


def parse_tracks(result: TrackSearchResult) -> list[dict[str, Any]]:
    """Parse every track in a search result."""
    return [parse_track(item) for item in result.items]


if __name__ == "__main__":
    # Manual check: one search request (5 tracks). Nothing is written to disk.
    from spotifypulse.spotify_auth import SpotifyTokenProvider

    provider = SpotifyTokenProvider.from_env()
    with SpotifyClient(provider) as spotify:
        search_result = search_tracks(spotify, "Daft Punk", max_results=5)

    print(
        f"Query: {search_result.query!r} | requests: {len(search_result.raw_responses)} "
        f"| tracks: {len(search_result.items)} | extracted_at: {search_result.extracted_at}"
    )
    for track in parse_tracks(search_result):
        print(
            f"- {track['track_name']} | {', '.join(track['artist_names'])} | "
            f"{track['album_name']} ({track['release_date']}) | "
            f"{track['duration_ms']} ms | {track['spotify_url']}"
        )
