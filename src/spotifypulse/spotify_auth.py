"""Spotify Web API authentication using the Client Credentials Flow.

Gets an app-level access token for public catalogue endpoints. The token is
cached in memory and renewed shortly before it expires. Neither the client
secret nor the token is ever logged or printed.
"""

from __future__ import annotations

import os
import time

import requests
from dotenv import load_dotenv

TOKEN_URL = "https://accounts.spotify.com/api/token"

# Renew the token this many seconds before it actually expires.
EXPIRY_MARGIN_SECONDS = 60


class SpotifyAuthError(Exception):
    """Raised when a Spotify access token cannot be obtained."""


class SpotifyTokenProvider:
    """Gets and caches a Spotify access token (Client Credentials Flow)."""

    def __init__(self, client_id: str, client_secret: str, timeout: int = 10) -> None:
        if not client_id or not client_secret:
            raise SpotifyAuthError("Spotify client ID and client secret must not be empty.")
        self._client_id = client_id
        self._client_secret = client_secret
        self._timeout = timeout
        self._access_token: str | None = None
        self._expires_at: float = 0.0  # Unix time when the cached token expires

    @classmethod
    def from_env(cls) -> SpotifyTokenProvider:
        """Create a provider from SPOTIFY_CLIENT_ID / SPOTIFY_CLIENT_SECRET in .env."""
        load_dotenv()
        client_id = os.getenv("SPOTIFY_CLIENT_ID", "").strip()
        client_secret = os.getenv("SPOTIFY_CLIENT_SECRET", "").strip()

        missing = [
            name
            for name, value in (
                ("SPOTIFY_CLIENT_ID", client_id),
                ("SPOTIFY_CLIENT_SECRET", client_secret),
            )
            if not value or value == "change_me"
        ]
        if missing:
            raise SpotifyAuthError(
                f"Missing Spotify credentials in .env: {', '.join(missing)}"
            )
        return cls(client_id, client_secret)

    @property
    def expires_in(self) -> int:
        """Seconds until the cached token expires (0 if there is no token)."""
        return max(0, int(self._expires_at - time.time()))

    def get_token(self) -> str:
        """Return a valid access token, requesting a new one if needed."""
        if self._access_token is None or time.time() >= self._expires_at - EXPIRY_MARGIN_SECONDS:
            self._request_token()
        assert self._access_token is not None
        return self._access_token

    def auth_header(self) -> dict[str, str]:
        """Return the Authorization header for Spotify Web API requests."""
        return {"Authorization": f"Bearer {self.get_token()}"}

    def invalidate(self) -> None:
        """Discard the cached token so the next get_token() requests a new one."""
        self._access_token = None
        self._expires_at = 0.0

    def _request_token(self) -> None:
        """Ask Spotify's token endpoint for a new access token."""
        try:
            response = requests.post(
                TOKEN_URL,
                data={"grant_type": "client_credentials"},
                auth=(self._client_id, self._client_secret),  # HTTP Basic auth
                timeout=self._timeout,
            )
        except requests.RequestException as exc:
            raise SpotifyAuthError(
                f"Could not reach Spotify token endpoint: {type(exc).__name__}"
            ) from None

        if response.status_code in (400, 401):
            raise SpotifyAuthError(
                f"Spotify rejected the credentials (HTTP {response.status_code}). "
                "Check SPOTIFY_CLIENT_ID / SPOTIFY_CLIENT_SECRET in .env."
            )
        if not response.ok:
            raise SpotifyAuthError(f"Spotify token request failed (HTTP {response.status_code}).")

        try:
            payload = response.json()
            self._access_token = payload["access_token"]
            self._expires_at = time.time() + int(payload["expires_in"])
        except (ValueError, KeyError, TypeError):
            raise SpotifyAuthError("Unexpected response from Spotify token endpoint.") from None


if __name__ == "__main__":
    # Manual check: confirms a token can be obtained. Never prints the token.
    provider = SpotifyTokenProvider.from_env()
    provider.get_token()
    print(f"Token obtained, expires in {provider.expires_in} s")
