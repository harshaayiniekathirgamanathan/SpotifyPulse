"""Minimal Spotify Web API client.

Handles HTTP GET requests, status codes and bounded retries. Authentication
is delegated to a SpotifyTokenProvider passed in by the caller. Neither the
access token nor the credentials are ever logged or included in errors.
"""

from __future__ import annotations

import time
from typing import Any

import requests

from spotifypulse.spotify_auth import SpotifyTokenProvider

BASE_URL = "https://api.spotify.com/v1"

# Server errors that are worth retrying.
RETRYABLE_STATUS_CODES = frozenset({500, 502, 503, 504})

# Exponential backoff for server errors: 1 s, 2 s, 4 s, ...
BACKOFF_BASE_SECONDS = 1

# Longest Retry-After (HTTP 429) we are willing to wait; longer means give up.
MAX_RETRY_AFTER_SECONDS = 60

# Maximum length of Spotify's error message included in exceptions.
MAX_ERROR_MESSAGE_LENGTH = 200


class SpotifyAPIError(Exception):
    """Raised when a Spotify Web API request fails."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class SpotifyClient:
    """Sends authenticated GET requests to the Spotify Web API.

    Retry policy (bounded):
    - HTTP 401: renew the token once and retry.
    - HTTP 429: wait for Retry-After (max MAX_RETRY_AFTER_SECONDS), then retry.
    - HTTP 5xx: retry with exponential backoff.
    429 and 5xx retries share the max_retries budget, so one call sends at
    most max_retries + 2 requests.
    """

    def __init__(
        self,
        token_provider: SpotifyTokenProvider,
        timeout: int = 10,
        max_retries: int = 3,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be zero or greater.")
        self._token_provider = token_provider
        self._timeout = timeout
        self._max_retries = max_retries
        self._session = requests.Session()

    def __enter__(self) -> SpotifyClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self._session.close()

    def get(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        """GET a Spotify API path (e.g. "/search") and return the JSON body unchanged."""
        url = f"{BASE_URL}/{path.lstrip('/')}"
        token_renewed = False
        retries = 0

        while True:
            try:
                response = self._session.get(
                    url,
                    params=params,
                    headers=self._token_provider.auth_header(),
                    timeout=self._timeout,
                )
            except requests.RequestException as exc:
                raise SpotifyAPIError(
                    f"Request to Spotify API failed: {type(exc).__name__}"
                ) from None

            status = response.status_code

            if 200 <= status < 300:
                return self._parse_json(response)

            if status == 401 and not token_renewed:
                self._token_provider.invalidate()
                token_renewed = True
                continue

            if status == 429 and retries < self._max_retries:
                wait_seconds = self._retry_after_seconds(response)
                if wait_seconds is not None:
                    retries += 1
                    time.sleep(wait_seconds)
                    continue

            if status in RETRYABLE_STATUS_CODES and retries < self._max_retries:
                time.sleep(BACKOFF_BASE_SECONDS * 2**retries)
                retries += 1
                continue

            raise self._error_from_response(response, path)

    @staticmethod
    def _parse_json(response: requests.Response) -> dict[str, Any]:
        """Return the JSON body, or an empty dict for an empty (e.g. 204) response."""
        if response.status_code == 204 or not response.content:
            return {}
        try:
            return response.json()
        except ValueError:
            raise SpotifyAPIError(
                "Spotify API returned invalid JSON.", response.status_code
            ) from None

    @staticmethod
    def _retry_after_seconds(response: requests.Response) -> int | None:
        """Seconds to wait from Retry-After, or None if longer than we accept."""
        try:
            seconds = max(1, int(response.headers.get("Retry-After", "1")))
        except ValueError:
            seconds = 1
        return seconds if seconds <= MAX_RETRY_AFTER_SECONDS else None

    @staticmethod
    def _error_from_response(response: requests.Response, path: str) -> SpotifyAPIError:
        """Build a SpotifyAPIError from Spotify's error body ({"error": {"message": ...}})."""
        status = response.status_code
        try:
            detail = str(response.json()["error"]["message"])[:MAX_ERROR_MESSAGE_LENGTH]
        except (ValueError, KeyError, TypeError):
            detail = response.reason or "unknown error"

        message = f"Spotify API error (HTTP {status}) for {path}: {detail}"
        if status == 403:
            message += " (may be caused by Spotify Development Mode restrictions)"
        elif status == 429:
            message += " (rate limited; retries exhausted or Retry-After too long)"
        return SpotifyAPIError(message, status)
