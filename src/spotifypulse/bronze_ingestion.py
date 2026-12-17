"""Bronze ingestion: Spotify track search responses -> MinIO Bronze layer.

Each ingestion is one batch with a unique batch_id, stored under:

    source=spotify_api/entity=track_search/ingest_date=YYYY-MM-DD/batch_id=<uuid>/
        page-0001.json   <- one Spotify API response, unchanged
        page-0002.json
        manifest.json    <- written LAST; marks the batch as complete

Bronze rules
------------
1. Write-once: Bronze objects are never overwritten or changed.
   MinioStorage.put_bytes() refuses to overwrite existing objects.
2. A batch is complete ONLY if its manifest.json exists. Readers (Silver)
   must ignore batch folders without a manifest.
3. The ONLY permitted deletion: if an ingestion fails before its manifest is
   written, the objects that this same run already uploaded are removed
   (best-effort cleanup of an incomplete batch). Completed batches are never
   deleted.
4. Before processing a batch, readers must call load_verified_batch(), which
   validates the manifest and verifies every page's size and SHA-256.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

from spotifypulse.minio_storage import MinioObjectExistsError, MinioStorage, MinioStorageError
from spotifypulse.spotify_tracks import TrackSearchResult

SOURCE = "spotify_api"
ENTITY = "track_search"
ENDPOINT = "/v1/search"
BRONZE_LAYER = "bronze"
MANIFEST_FILE_NAME = "manifest.json"
MANIFEST_VERSION = 1
PRODUCER = "spotifypulse.bronze_ingestion"
JSON_CONTENT_TYPE = "application/json; charset=utf-8"

_SHA256_PATTERN = re.compile(r"^[0-9a-f]{64}$")
_MAX_REPORTED_PROBLEMS = 10


class BronzeIngestionError(Exception):
    """Raised when a batch could not be written completely to Bronze.

    leftover_objects lists objects of the incomplete batch that could not be
    cleaned up. They are harmless: the batch has no manifest, so it is ignored.
    """

    def __init__(self, message: str, batch_id: str, leftover_objects: list[str]) -> None:
        super().__init__(message)
        self.batch_id = batch_id
        self.leftover_objects = leftover_objects


class ManifestValidationError(Exception):
    """Raised when a manifest does not have the expected structure."""


class BatchVerificationError(Exception):
    """Raised when a stored batch fails validation or checksum verification."""


@dataclass(frozen=True)
class BronzeIngestionResult:
    """Summary of a successfully written Bronze batch."""

    batch_id: str
    bucket: str
    prefix: str
    page_object_names: list[str]
    manifest_object_name: str
    page_count: int
    item_count: int


@dataclass(frozen=True)
class VerifiedBatch:
    """A Bronze batch whose manifest and page checksums have been verified."""

    manifest: dict[str, Any]
    raw_responses: list[dict[str, Any]]  # page contents, in page order


@dataclass(frozen=True)
class _PreparedPage:
    """One page serialized in memory and ready to upload."""

    object_name: str
    data: bytes
    entry: dict[str, Any]  # this page's entry in manifest["pages"]


# ---------------------------------------------------------------------------
# Small helpers (no MinIO access)
# ---------------------------------------------------------------------------

def generate_batch_id() -> str:
    """Return a new random batch ID (UUID4)."""
    return str(uuid.uuid4())


def build_batch_prefix(ingest_date: date, batch_id: str) -> str:
    """Return the batch folder path, ending with "/"."""
    return (
        f"source={SOURCE}/entity={ENTITY}/"
        f"ingest_date={ingest_date.isoformat()}/batch_id={batch_id}/"
    )


def page_object_name(prefix: str, page_number: int) -> str:
    """Return the object name of a page, e.g. ".../page-0001.json"."""
    return f"{prefix}page-{page_number:04d}.json"


def manifest_object_name(prefix: str) -> str:
    """Return the object name of a batch's manifest."""
    return f"{prefix}{MANIFEST_FILE_NAME}"


def serialize_response(response: dict[str, Any]) -> bytes:
    """Serialize a raw Spotify response to UTF-8 JSON bytes, unchanged.

    Key order is preserved and nothing is added or removed.
    """
    return json.dumps(response, ensure_ascii=False).encode("utf-8")


def sha256_hex(data: bytes) -> str:
    """Return the SHA-256 hex digest of exactly these bytes."""
    return hashlib.sha256(data).hexdigest()


def _page_stats(response: dict[str, Any]) -> tuple[int | None, int | None, int]:
    """Read offset, limit and the number of (non-null) items from a response."""
    tracks = response.get("tracks") or {}
    items = tracks.get("items") or []
    return tracks.get("offset"), tracks.get("limit"), sum(1 for item in items if item)


def build_manifest(
    *,
    batch_id: str,
    result: TrackSearchResult,
    ingested_at: datetime,
    bucket: str,
    prefix: str,
    page_entries: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble the manifest for a batch. Contains no credentials or tokens."""
    return {
        "manifest_version": MANIFEST_VERSION,
        "batch_id": batch_id,
        "source": SOURCE,
        "entity": ENTITY,
        "endpoint": ENDPOINT,
        "query": result.query,
        "market": result.market,
        "extracted_at": result.extracted_at,
        "ingested_at": ingested_at.isoformat(),
        "ingest_date": ingested_at.date().isoformat(),
        "bucket": bucket,
        "prefix": prefix,
        "page_count": len(page_entries),
        "item_count": sum(entry["item_count"] for entry in page_entries),
        "pages": page_entries,
        "producer": PRODUCER,
    }


def serialize_manifest(manifest: dict[str, Any]) -> bytes:
    """Serialize a manifest to readable, indented UTF-8 JSON bytes."""
    return json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")


# ---------------------------------------------------------------------------
# Manifest validation (used before upload and before Silver processing)
# ---------------------------------------------------------------------------

def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_utc_timestamp(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _is_uuid(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


def validate_manifest(manifest: Any) -> None:
    """Check the manifest's structure and internal consistency.

    Raises ManifestValidationError listing the problems found. Checks types,
    required fields, the folder path, page numbering, object names, checksum
    format and that page_count / item_count match the page entries.
    """
    if not isinstance(manifest, dict):
        raise ManifestValidationError("Manifest must be a JSON object.")

    problems: list[str] = []

    def check(condition: bool, problem: str) -> None:
        if not condition:
            problems.append(problem)

    check(manifest.get("manifest_version") == MANIFEST_VERSION,
          f"manifest_version must be {MANIFEST_VERSION}")
    check(_is_uuid(manifest.get("batch_id")), "batch_id must be a UUID")
    check(manifest.get("source") == SOURCE, f"source must be {SOURCE!r}")
    check(manifest.get("entity") == ENTITY, f"entity must be {ENTITY!r}")
    check(isinstance(manifest.get("endpoint"), str), "endpoint must be a string")
    query = manifest.get("query")
    check(isinstance(query, str) and bool(query.strip()), "query must be a non-empty string")
    check(manifest.get("market") is None or isinstance(manifest.get("market"), str),
          "market must be a string or null")
    check(_is_utc_timestamp(manifest.get("extracted_at")),
          "extracted_at must be an ISO 8601 timestamp with timezone")
    check(_is_utc_timestamp(manifest.get("ingested_at")),
          "ingested_at must be an ISO 8601 timestamp with timezone")
    check(isinstance(manifest.get("bucket"), str) and bool(manifest.get("bucket")),
          "bucket must be a non-empty string")

    # ingest_date must be a valid date matching ingested_at, and the prefix must match both.
    ingest_date: date | None = None
    try:
        ingest_date = date.fromisoformat(manifest.get("ingest_date"))
    except (TypeError, ValueError):
        problems.append("ingest_date must be YYYY-MM-DD")
    if ingest_date and _is_utc_timestamp(manifest.get("ingested_at")):
        check(datetime.fromisoformat(manifest["ingested_at"]).date() == ingest_date,
              "ingest_date must match the date of ingested_at")
    prefix = manifest.get("prefix")
    if ingest_date and _is_uuid(manifest.get("batch_id")):
        check(prefix == build_batch_prefix(ingest_date, manifest["batch_id"]),
              "prefix does not match source/entity/ingest_date/batch_id")

    pages = manifest.get("pages")
    if not isinstance(pages, list) or not pages:
        problems.append("pages must be a non-empty list")
        pages = []
    check(manifest.get("page_count") == len(pages), "page_count must equal the number of pages")

    item_total = 0
    for index, page in enumerate(pages, start=1):
        label = f"pages[{index}]"
        if not isinstance(page, dict):
            problems.append(f"{label} must be an object")
            continue
        check(page.get("page_number") == index, f"{label}.page_number must be {index}")
        if isinstance(prefix, str):
            check(page.get("object_name") == page_object_name(prefix, index),
                  f"{label}.object_name does not match the expected name")
        check(isinstance(page.get("sha256"), str)
              and bool(_SHA256_PATTERN.match(page["sha256"])),
              f"{label}.sha256 must be 64 lowercase hex characters")
        check(_is_int(page.get("size_bytes")) and page["size_bytes"] > 0,
              f"{label}.size_bytes must be a positive integer")
        for key in ("offset", "limit"):
            check(page.get(key) is None or (_is_int(page[key]) and page[key] >= 0),
                  f"{label}.{key} must be a non-negative integer or null")
        if _is_int(page.get("item_count")) and page["item_count"] >= 0:
            item_total += page["item_count"]
        else:
            problems.append(f"{label}.item_count must be a non-negative integer")
    check(manifest.get("item_count") == item_total,
          "item_count must equal the sum of the pages' item_count")

    if problems:
        shown = problems[:_MAX_REPORTED_PROBLEMS]
        more = len(problems) - len(shown)
        suffix = f" (and {more} more)" if more else ""
        raise ManifestValidationError("Invalid manifest: " + "; ".join(shown) + suffix)


# ---------------------------------------------------------------------------
# Ingestion (write)
# ---------------------------------------------------------------------------

def ingest_track_search(
    storage: MinioStorage,
    result: TrackSearchResult,
    *,
    batch_id: str | None = None,
    now: datetime | None = None,
) -> BronzeIngestionResult:
    """Write a TrackSearchResult to Bronze as one batch.

    Steps: validate input -> serialize all pages and compute checksums in
    memory -> build and validate the manifest -> upload pages in order ->
    upload manifest.json last.

    On any upload failure, the manifest is not written, the objects this run
    already uploaded are removed (the only permitted Bronze deletion), and
    BronzeIngestionError is raised.

    batch_id and now can be passed for tests; by default a new UUID4 and the
    current UTC time are used.
    """
    if not result.raw_responses:
        raise ValueError("TrackSearchResult has no raw responses to ingest.")

    batch_id = batch_id or generate_batch_id()
    if not _is_uuid(batch_id):
        raise ValueError("batch_id must be a UUID string.")

    ingested_at = now or datetime.now(timezone.utc)
    if ingested_at.tzinfo is None:
        raise ValueError("now must be timezone-aware.")
    ingested_at = ingested_at.astimezone(timezone.utc)

    bucket = storage.bucket(BRONZE_LAYER)
    prefix = build_batch_prefix(ingested_at.date(), batch_id)

    # 1. Serialize every page and compute checksums BEFORE any upload.
    pages: list[_PreparedPage] = []
    for page_number, response in enumerate(result.raw_responses, start=1):
        data = serialize_response(response)
        offset, limit, item_count = _page_stats(response)
        object_name = page_object_name(prefix, page_number)
        pages.append(
            _PreparedPage(
                object_name=object_name,
                data=data,
                entry={
                    "page_number": page_number,
                    "object_name": object_name,
                    "sha256": sha256_hex(data),
                    "size_bytes": len(data),
                    "offset": offset,
                    "limit": limit,
                    "item_count": item_count,
                },
            )
        )

    # 2. Build the manifest and check it before writing anything.
    manifest = build_manifest(
        batch_id=batch_id,
        result=result,
        ingested_at=ingested_at,
        bucket=bucket,
        prefix=prefix,
        page_entries=[page.entry for page in pages],
    )
    validate_manifest(manifest)
    manifest_bytes = serialize_manifest(manifest)
    manifest_name = manifest_object_name(prefix)

    # 3. Upload pages, then the manifest last.
    uploaded: list[str] = []
    try:
        for page in pages:
            storage.put_bytes(
                BRONZE_LAYER,
                page.object_name,
                page.data,
                content_type=JSON_CONTENT_TYPE,
                metadata={
                    "source": SOURCE,
                    "entity": ENTITY,
                    "batch-id": batch_id,
                    "page-number": str(page.entry["page_number"]),
                    "sha256": page.entry["sha256"],
                },
            )
            uploaded.append(page.object_name)

        # If this upload fails, the manifest may still have been stored
        # (e.g. timeout after the server saved it), so include it in cleanup.
        uploaded.append(manifest_name)
        storage.put_bytes(
            BRONZE_LAYER,
            manifest_name,
            manifest_bytes,
            content_type=JSON_CONTENT_TYPE,
            metadata={"source": SOURCE, "entity": ENTITY, "batch-id": batch_id},
        )
    except MinioStorageError as exc:
        # An object that already existed was not written by this run: never remove it.
        if isinstance(exc, MinioObjectExistsError) and uploaded and uploaded[-1] == manifest_name:
            uploaded.pop()
        # WRITE-ONCE EXCEPTION: remove only this run's objects of the
        # incomplete batch. Never touches other batches or existing objects.
        leftover = storage.remove_objects(BRONZE_LAYER, uploaded)
        cleanup_note = (
            f"Cleanup left {len(leftover)} object(s); the batch has no manifest and is ignored."
            if leftover
            else "Incomplete batch cleaned up."
        )
        raise BronzeIngestionError(
            f"Bronze ingestion failed for batch {batch_id}: {exc} {cleanup_note}",
            batch_id,
            leftover,
        ) from None

    return BronzeIngestionResult(
        batch_id=batch_id,
        bucket=bucket,
        prefix=prefix,
        page_object_names=[page.object_name for page in pages],
        manifest_object_name=manifest_name,
        page_count=manifest["page_count"],
        item_count=manifest["item_count"],
    )


# ---------------------------------------------------------------------------
# Verification (read) - for Silver processing
# ---------------------------------------------------------------------------

def load_verified_batch(storage: MinioStorage, prefix: str) -> VerifiedBatch:
    """Load a Bronze batch only after verifying it.

    1. Download and parse manifest.json (missing manifest = incomplete batch).
    2. validate_manifest(), and check that prefix and bucket match.
    3. Download every page and check its size and SHA-256 against the manifest.
    4. Parse the pages as JSON.

    Raises BatchVerificationError on any problem. Read-only.
    """
    if not prefix.endswith("/"):
        raise ValueError("prefix must end with '/'.")

    manifest_name = manifest_object_name(prefix)
    try:
        manifest_bytes = storage.get_bytes(BRONZE_LAYER, manifest_name)
    except MinioStorageError as exc:
        if exc.code == "NoSuchKey":
            raise BatchVerificationError(
                f"No manifest found at {manifest_name}; the batch is incomplete and must be ignored."
            ) from None
        raise

    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise BatchVerificationError(f"Manifest is not valid UTF-8 JSON: {manifest_name}") from None

    try:
        validate_manifest(manifest)
    except ManifestValidationError as exc:
        raise BatchVerificationError(f"{manifest_name}: {exc}") from None

    if manifest["prefix"] != prefix:
        raise BatchVerificationError("Manifest prefix does not match the batch folder.")
    if manifest["bucket"] != storage.bucket(BRONZE_LAYER):
        raise BatchVerificationError("Manifest bucket does not match the configured Bronze bucket.")

    raw_responses: list[dict[str, Any]] = []
    for page in manifest["pages"]:
        object_name = page["object_name"]
        try:
            data = storage.get_bytes(BRONZE_LAYER, object_name)
        except MinioStorageError as exc:
            if exc.code == "NoSuchKey":
                raise BatchVerificationError(f"Page listed in manifest is missing: {object_name}") from None
            raise
        if len(data) != page["size_bytes"]:
            raise BatchVerificationError(f"Size mismatch for {object_name}.")
        if sha256_hex(data) != page["sha256"]:
            raise BatchVerificationError(f"SHA-256 checksum mismatch for {object_name}.")
        try:
            raw_responses.append(json.loads(data.decode("utf-8")))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise BatchVerificationError(f"Page is not valid UTF-8 JSON: {object_name}") from None

    return VerifiedBatch(manifest=manifest, raw_responses=raw_responses)


if __name__ == "__main__":
    # Manual check: one Spotify search (5 tracks) -> one Bronze batch -> verify it.
    # Never prints credentials or tokens.
    from spotifypulse.spotify_auth import SpotifyTokenProvider
    from spotifypulse.spotify_client import SpotifyClient
    from spotifypulse.spotify_tracks import search_tracks

    minio_storage = MinioStorage.from_config()
    with SpotifyClient(SpotifyTokenProvider.from_env()) as spotify:
        search_result = search_tracks(spotify, "Daft Punk", max_results=5)

    ingestion = ingest_track_search(minio_storage, search_result)
    print(f"Batch {ingestion.batch_id}: {ingestion.page_count} page(s), {ingestion.item_count} track(s)")
    print(f"Bucket: {ingestion.bucket}")
    for name in [*ingestion.page_object_names, ingestion.manifest_object_name]:
        print(f"  {name}")

    verified = load_verified_batch(minio_storage, ingestion.prefix)
    print(f"Verified: manifest valid, {len(verified.raw_responses)} page checksum(s) match")
