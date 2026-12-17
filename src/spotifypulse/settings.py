"""Project settings: config/settings.yaml (not secret) and .env (secrets).

All paths are resolved from the project root, not the current working
directory, so this works the same from VS Code, a terminal or tests.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

# src/spotifypulse/settings.py -> project root is two levels above src/spotifypulse
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SETTINGS_PATH = PROJECT_ROOT / "config" / "settings.yaml"
ENV_PATH = PROJECT_ROOT / ".env"

MEDALLION_LAYERS = ("bronze", "silver", "gold")


class SettingsError(Exception):
    """Raised when project settings are missing or invalid."""


def load_env() -> None:
    """Load the project's .env file into environment variables (if it exists).

    Variables that are already set in the environment take precedence.
    """
    load_dotenv(ENV_PATH)


@lru_cache(maxsize=1)
def load_settings() -> dict[str, Any]:
    """Read config/settings.yaml once and return it as a dict."""
    try:
        with SETTINGS_PATH.open(encoding="utf-8") as file:
            settings = yaml.safe_load(file)
    except FileNotFoundError:
        raise SettingsError(f"Settings file not found: {SETTINGS_PATH}") from None
    except yaml.YAMLError as exc:
        raise SettingsError(f"Invalid YAML in {SETTINGS_PATH}: {exc}") from None

    if not isinstance(settings, dict):
        raise SettingsError(f"{SETTINGS_PATH} must contain a YAML mapping.")
    return settings


def get_bucket_names() -> dict[str, str]:
    """Return the MinIO bucket name for each medallion layer."""
    buckets = (load_settings().get("storage") or {}).get("buckets") or {}

    missing = [
        f"storage.buckets.{layer}"
        for layer in MEDALLION_LAYERS
        if not isinstance(buckets.get(layer), str) or not buckets[layer].strip()
    ]
    if missing:
        raise SettingsError(
            f"Missing bucket names in {SETTINGS_PATH.name}: {', '.join(missing)}"
        )
    return {layer: buckets[layer].strip() for layer in MEDALLION_LAYERS}
