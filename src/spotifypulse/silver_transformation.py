"""Bronze -> Silver transformation for Spotify track search data.

Reads every complete, verified Bronze batch of one ingest date, flattens the
Spotify JSON with pandas into four normalized datasets and writes them as
Parquet to the Silver bucket:

    source=spotify_api/entity=tracks/ingest_date=YYYY-MM-DD/run_id=<uuid>/
        tracks.parquet
        artists.parquet
        albums.parquet
        track_artists.parquet
        _manifest.json      <- written LAST; marks the run as complete

Silver rules
------------
1. Write-once: every run writes to a new run_id folder; existing objects are
   never overwritten (MinioStorage.put_bytes() refuses). Re-running for the
   same date creates a new run and keeps previous outputs.
2. A Silver run is complete ONLY if its _manifest.json exists.
3. The ONLY permitted deletion: if a run fails before its _manifest.json is
   written, the objects this same run uploaded are removed (best-effort
   cleanup of an incomplete run).
4. Bronze is only read, never modified. Every Bronze batch is verified
   (manifest + page checksums) with load_verified_batch() before use.
5. No values are invented: missing or wrongly typed fields become null.
   Rows whose primary key is missing cannot be stored in Silver; they are
   counted in the manifest under "rejected" and remain available in Bronze.
"""

from __future__ import annotations

import json
import sys
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from spotifypulse.bronze_ingestion import (
    BRONZE_LAYER,
    ENTITY as BRONZE_ENTITY,
    SOURCE,
    BatchVerificationError,
    VerifiedBatch,
    load_verified_batch,
    manifest_object_name,
    sha256_hex,
)
from spotifypulse.minio_storage import MinioObjectExistsError, MinioStorage, MinioStorageError
from spotifypulse.spotify_tracks import TrackSearchResult

SILVER_LAYER = "silver"
SILVER_ENTITY = "tracks"
SILVER_MANIFEST_FILE_NAME = "_manifest.json"
SILVER_MANIFEST_VERSION = 1
PRODUCER = "spotifypulse.silver_transformation"
PARQUET_CONTENT_TYPE = "application/vnd.apache.parquet"
JSON_CONTENT_TYPE = "application/json; charset=utf-8"
PARQUET_COMPRESSION = "snappy"


@dataclass(frozen=True)
class SilverDataset:
    """Definition of one Silver dataset: file name, exact schema and primary key."""

    name: str
    file_name: str
    schema: pa.Schema
    primary_key: tuple[str, ...]

    @property
    def columns(self) -> list[str]:
        return self.schema.names


# Exact Silver schemas. Primary-key columns are non-nullable.
SILVER_DATASETS: dict[str, SilverDataset] = {
    "tracks": SilverDataset(
        name="tracks",
        file_name="tracks.parquet",
        schema=pa.schema([
            pa.field("track_id", pa.string(), nullable=False),
            pa.field("track_name", pa.string()),
            pa.field("album_id", pa.string()),
            pa.field("duration_ms", pa.int64()),
            pa.field("explicit", pa.bool_()),
            pa.field("isrc", pa.string()),
            pa.field("track_number", pa.int64()),
            pa.field("disc_number", pa.int64()),
        ]),
        primary_key=("track_id",),
    ),
    "artists": SilverDataset(
        name="artists",
        file_name="artists.parquet",
        schema=pa.schema([
            pa.field("artist_id", pa.string(), nullable=False),
            pa.field("artist_name", pa.string()),
        ]),
        primary_key=("artist_id",),
    ),
    "albums": SilverDataset(
        name="albums",
        file_name="albums.parquet",
        schema=pa.schema([
            pa.field("album_id", pa.string(), nullable=False),
            pa.field("album_name", pa.string()),
            pa.field("album_type", pa.string()),
            pa.field("release_date", pa.string()),
            pa.field("release_date_precision", pa.string()),
            pa.field("total_tracks", pa.int64()),
        ]),
        primary_key=("album_id",),
    ),
    "track_artists": SilverDataset(
        name="track_artists",
        file_name="track_artists.parquet",
        schema=pa.schema([
            pa.field("track_id", pa.string(), nullable=False),
            pa.field("artist_id", pa.string(), nullable=False),
            pa.field("artist_position", pa.int64(), nullable=False),
        ]),
        primary_key=("track_id", "artist_id"),
    ),
}

# Arrow type -> nullable pandas dtype.
_PANDAS_DTYPES = {pa.string(): "string", pa.int64(): "Int64", pa.bool_(): "boolean"}

# Internal column holding the order of each occurrence (batch -> page -> item).
_SEQ = "_seq"


class SilverTransformationError(Exception):
    """Raised when a Silver run cannot be completed.

    leftover_objects lists objects of an incomplete run that could not be
    cleaned up. They are harmless: the run has no _manifest.json.
    """

    def __init__(
        self, message: str, run_id: str | None = None, leftover_objects: list[str] | None = None
    ) -> None:
        super().__init__(message)
        self.run_id = run_id
        self.leftover_objects = leftover_objects or []


@dataclass(frozen=True)
class SourceBatch:
    """A verified Bronze batch used as input, with its lineage details."""

    prefix: str
    manifest_sha256: str
    verified: VerifiedBatch

    @property
    def batch_id(self) -> str:
        return self.verified.manifest["batch_id"]

    @property
    def ingested_at(self) -> str:
        return self.verified.manifest["ingested_at"]


@dataclass
class ExtractedRows:
    """Flat rows extracted from Bronze, one per occurrence, before de-duplication."""

    tracks: list[dict[str, Any]] = field(default_factory=list)
    artists: list[dict[str, Any]] = field(default_factory=list)
    albums: list[dict[str, Any]] = field(default_factory=list)
    track_artists: list[dict[str, Any]] = field(default_factory=list)
    rejected: Counter[str] = field(default_factory=Counter)


@dataclass(frozen=True)
class SilverTransformationResult:
    """Summary of a completed Silver run."""

    run_id: str
    ingest_date: str
    bucket: str
    prefix: str
    object_names: list[str]
    manifest_object_name: str
    row_counts: dict[str, int]
    source_batch_ids: list[str]
    skipped_incomplete_batches: list[str]
    rejected: dict[str, int]


# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------

def bronze_date_prefix(ingest_date: date) -> str:
    """Bronze folder holding all track search batches of one ingest date."""
    return f"source={SOURCE}/entity={BRONZE_ENTITY}/ingest_date={ingest_date.isoformat()}/"


def build_silver_prefix(ingest_date: date, run_id: str) -> str:
    """Silver run folder, ending with "/"."""
    return (
        f"source={SOURCE}/entity={SILVER_ENTITY}/"
        f"ingest_date={ingest_date.isoformat()}/run_id={run_id}/"
    )


# ---------------------------------------------------------------------------
# 1. Read Bronze
# ---------------------------------------------------------------------------

def find_batch_prefixes(storage: MinioStorage, ingest_date: date) -> tuple[list[str], list[str]]:
    """Return (complete, incomplete) Bronze batch prefixes for an ingest date.

    A batch is complete only if its manifest.json exists.
    """
    date_prefix = bronze_date_prefix(ingest_date)
    names = storage.list_object_names(BRONZE_LAYER, date_prefix)
    name_set = set(names)

    batch_prefixes = sorted({
        date_prefix + name[len(date_prefix):].split("/", 1)[0] + "/"
        for name in names
        if name[len(date_prefix):].startswith("batch_id=") and "/" in name[len(date_prefix):]
    })
    complete = [p for p in batch_prefixes if manifest_object_name(p) in name_set]
    incomplete = [p for p in batch_prefixes if p not in complete]
    return complete, incomplete


def load_source_batches(storage: MinioStorage, prefixes: list[str]) -> list[SourceBatch]:
    """Verify and load Bronze batches, ordered by ingested_at (oldest first).

    Any verification failure stops the run: no batch is silently skipped.
    """
    sources: list[SourceBatch] = []
    for prefix in prefixes:
        try:
            verified = load_verified_batch(storage, prefix)
        except BatchVerificationError as exc:
            raise SilverTransformationError(f"Bronze batch failed verification: {exc}") from None
        # Checksum of the manifest itself, for lineage.
        manifest_bytes = storage.get_bytes(BRONZE_LAYER, manifest_object_name(prefix))
        sources.append(SourceBatch(prefix, sha256_hex(manifest_bytes), verified))

    return sorted(sources, key=lambda source: (source.ingested_at, source.batch_id))


# ---------------------------------------------------------------------------
# 2. Extract (flatten nested JSON)
# ---------------------------------------------------------------------------

def _as_str(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _as_id(value: Any) -> str | None:
    """An ID must be a non-empty string; anything else counts as missing."""
    return value if isinstance(value, str) and value.strip() else None


def _as_int(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _as_bool(value: Any) -> bool | None:
    return value if isinstance(value, bool) else None


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def extract_rows(sources: list[SourceBatch]) -> ExtractedRows:
    """Flatten every track occurrence into rows for the four datasets.

    Each occurrence gets a sequence number (_seq) in batch -> page -> item
    order, so "latest" is well defined during de-duplication. Values are
    copied as they are; missing or wrongly typed values become None.
    """
    rows = ExtractedRows()
    seq = 0

    for source in sources:
        manifest = source.verified.manifest
        # Reuse TrackSearchResult.items to get the raw track objects from the pages.
        search_result = TrackSearchResult(
            query=manifest["query"],
            market=manifest["market"],
            extracted_at=manifest["extracted_at"],
            raw_responses=source.verified.raw_responses,
        )

        for item in search_result.items:
            seq += 1
            if not isinstance(item, dict):
                rows.rejected["track_not_an_object"] += 1
                continue

            track_id = _as_id(item.get("id"))
            if track_id is None:
                rows.rejected["track_missing_id"] += 1
                continue

            album = _as_dict(item.get("album"))
            album_id = _as_id(album.get("id"))

            rows.tracks.append({
                _SEQ: seq,
                "track_id": track_id,
                "track_name": _as_str(item.get("name")),
                "album_id": album_id,
                "duration_ms": _as_int(item.get("duration_ms")),
                "explicit": _as_bool(item.get("explicit")),
                "isrc": _as_str(_as_dict(item.get("external_ids")).get("isrc")),
                "track_number": _as_int(item.get("track_number")),
                "disc_number": _as_int(item.get("disc_number")),
            })

            if album_id is not None:
                rows.albums.append({
                    _SEQ: seq,
                    "album_id": album_id,
                    "album_name": _as_str(album.get("name")),
                    "album_type": _as_str(album.get("album_type")),
                    "release_date": _as_str(album.get("release_date")),  # kept as-is
                    "release_date_precision": _as_str(album.get("release_date_precision")),
                    "total_tracks": _as_int(album.get("total_tracks")),
                })
            elif album:
                rows.rejected["album_missing_id"] += 1

            artists = item.get("artists") if isinstance(item.get("artists"), list) else []
            # Position follows Spotify's order, starting at 1. If an artist has
            # no ID it is skipped, and the other artists keep their original position.
            for position, artist in enumerate(artists, start=1):
                artist = _as_dict(artist)
                artist_id = _as_id(artist.get("id"))
                if artist_id is None:
                    rows.rejected["artist_missing_id"] += 1
                    continue
                rows.artists.append({
                    _SEQ: seq,
                    "artist_id": artist_id,
                    "artist_name": _as_str(artist.get("name")),
                })
                rows.track_artists.append({
                    _SEQ: seq,
                    "track_id": track_id,
                    "artist_id": artist_id,
                    "artist_position": position,
                })

    return rows


# ---------------------------------------------------------------------------
# 3. Transform (pandas)
# ---------------------------------------------------------------------------

def _to_frame(rows: list[dict[str, Any]], dataset: SilverDataset) -> pd.DataFrame:
    """Build a DataFrame with the _seq column plus the dataset's columns."""
    return pd.DataFrame.from_records(rows, columns=[_SEQ, *dataset.columns])


def _finalize(frame: pd.DataFrame, dataset: SilverDataset) -> pd.DataFrame:
    """Drop _seq, apply exact column order and nullable dtypes, sort by key."""
    frame = frame[dataset.columns].astype(
        {f.name: _PANDAS_DTYPES[f.type] for f in dataset.schema}
    )
    frame = frame.sort_values(list(dataset.primary_key), kind="stable").reset_index(drop=True)
    _check_primary_key(frame, dataset)
    return frame


def _check_primary_key(frame: pd.DataFrame, dataset: SilverDataset) -> None:
    """Safety check: primary keys must be non-null and unique."""
    key = list(dataset.primary_key)
    if frame[key].isna().any().any():
        raise SilverTransformationError(f"{dataset.name}: primary key contains nulls.")
    if frame.duplicated(subset=key).any():
        raise SilverTransformationError(f"{dataset.name}: primary key is not unique.")


def build_silver_tables(
    rows: ExtractedRows,
) -> tuple[dict[str, pd.DataFrame], dict[str, dict[str, int]]]:
    """De-duplicate and type the four datasets.

    Rules:
    - tracks: keep the latest occurrence per track_id.
    - track_artists: taken from the same occurrence as the kept track, so a
      track's artist list comes from one consistent response; if an artist
      appears twice for a track, the first position is kept.
    - artists / albums: keep the latest occurrence per ID.

    Returns (tables, row_stats) where row_stats has input/output row counts.
    """
    datasets = SILVER_DATASETS

    tracks = _to_frame(rows.tracks, datasets["tracks"]).sort_values(_SEQ, kind="stable")
    tracks = tracks.drop_duplicates(subset="track_id", keep="last")
    kept_occurrences = set(tracks[_SEQ])

    track_artists = _to_frame(rows.track_artists, datasets["track_artists"])
    track_artists = track_artists[track_artists[_SEQ].isin(kept_occurrences)]
    track_artists = track_artists.sort_values([_SEQ, "artist_position"], kind="stable")
    track_artists = track_artists.drop_duplicates(subset=["track_id", "artist_id"], keep="first")

    artists = _to_frame(rows.artists, datasets["artists"]).sort_values(_SEQ, kind="stable")
    artists = artists.drop_duplicates(subset="artist_id", keep="last")

    albums = _to_frame(rows.albums, datasets["albums"]).sort_values(_SEQ, kind="stable")
    albums = albums.drop_duplicates(subset="album_id", keep="last")

    tables = {
        "tracks": _finalize(tracks, datasets["tracks"]),
        "artists": _finalize(artists, datasets["artists"]),
        "albums": _finalize(albums, datasets["albums"]),
        "track_artists": _finalize(track_artists, datasets["track_artists"]),
    }
    input_counts = {
        "tracks": len(rows.tracks),
        "artists": len(rows.artists),
        "albums": len(rows.albums),
        "track_artists": len(rows.track_artists),
    }
    row_stats = {
        name: {
            "input_rows": input_counts[name],
            "output_rows": len(table),
            "rows_removed": input_counts[name] - len(table),
        }
        for name, table in tables.items()
    }
    return tables, row_stats


# ---------------------------------------------------------------------------
# 4. Parquet
# ---------------------------------------------------------------------------

def to_parquet_bytes(frame: pd.DataFrame, schema: pa.Schema) -> bytes:
    """Convert a DataFrame to Parquet bytes in memory using the exact schema."""
    try:
        table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
    except (pa.ArrowInvalid, pa.ArrowTypeError) as exc:
        raise SilverTransformationError(f"Could not convert data to Parquet schema: {exc}") from None
    sink = pa.BufferOutputStream()
    pq.write_table(table, sink, compression=PARQUET_COMPRESSION)
    return sink.getvalue().to_pybytes()


# ---------------------------------------------------------------------------
# 5. Manifest
# ---------------------------------------------------------------------------

def build_silver_manifest(
    *,
    run_id: str,
    ingest_date: date,
    created_at: datetime,
    bucket: str,
    prefix: str,
    sources: list[SourceBatch],
    skipped_incomplete: list[str],
    dataset_entries: list[dict[str, Any]],
    row_stats: dict[str, dict[str, int]],
    rejected: dict[str, int],
) -> dict[str, Any]:
    """Assemble the Silver run manifest (lineage, files, checksums, counts)."""
    return {
        "manifest_version": SILVER_MANIFEST_VERSION,
        "run_id": run_id,
        "layer": SILVER_LAYER,
        "source": SOURCE,
        "entity": SILVER_ENTITY,
        "ingest_date": ingest_date.isoformat(),
        "created_at": created_at.isoformat(),
        "bucket": bucket,
        "prefix": prefix,
        "source_batches": [
            {
                "batch_id": source.batch_id,
                "prefix": source.prefix,
                "ingested_at": source.ingested_at,
                "manifest_sha256": source.manifest_sha256,
                "page_count": source.verified.manifest["page_count"],
                "item_count": source.verified.manifest["item_count"],
            }
            for source in sources
        ],
        "skipped_incomplete_batches": skipped_incomplete,
        "datasets": dataset_entries,
        "row_stats": row_stats,
        "rejected": rejected,
        "producer": PRODUCER,
    }


# ---------------------------------------------------------------------------
# 6. Orchestration
# ---------------------------------------------------------------------------

def transform_bronze_to_silver(
    storage: MinioStorage,
    ingest_date: date,
    *,
    run_id: str | None = None,
    now: datetime | None = None,
) -> SilverTransformationResult:
    """Run Bronze -> Silver for one ingest date.

    Steps: find complete Bronze batches -> verify and load them -> extract
    rows -> de-duplicate and type with pandas -> Parquet bytes in memory ->
    upload the four files -> upload _manifest.json last.

    run_id and now can be passed for tests; by default a new UUID4 and the
    current UTC time are used.
    """
    run_id = run_id or str(uuid.uuid4())
    created_at = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    bucket = storage.bucket(SILVER_LAYER)
    prefix = build_silver_prefix(ingest_date, run_id)

    # 1. Find and verify Bronze batches (read-only).
    complete, incomplete = find_batch_prefixes(storage, ingest_date)
    if not complete:
        raise SilverTransformationError(
            f"No complete Bronze batches found for ingest_date={ingest_date.isoformat()}."
        )
    sources = load_source_batches(storage, complete)

    # 2-3. Extract and transform.
    rows = extract_rows(sources)
    tables, row_stats = build_silver_tables(rows)

    # 4. Convert every dataset to Parquet BEFORE any upload.
    files: list[tuple[str, bytes, dict[str, Any]]] = []
    for name, dataset in SILVER_DATASETS.items():
        data = to_parquet_bytes(tables[name], dataset.schema)
        object_name = f"{prefix}{dataset.file_name}"
        files.append((object_name, data, {
            "name": name,
            "object_name": object_name,
            "format": "parquet",
            "rows": len(tables[name]),
            "sha256": sha256_hex(data),
            "size_bytes": len(data),
            "primary_key": list(dataset.primary_key),
            "columns": [{"name": f.name, "type": str(f.type)} for f in dataset.schema],
        }))

    manifest = build_silver_manifest(
        run_id=run_id,
        ingest_date=ingest_date,
        created_at=created_at,
        bucket=bucket,
        prefix=prefix,
        sources=sources,
        skipped_incomplete=incomplete,
        dataset_entries=[entry for _, _, entry in files],
        row_stats=row_stats,
        rejected=dict(sorted(rows.rejected.items())),
    )
    manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
    manifest_name = f"{prefix}{SILVER_MANIFEST_FILE_NAME}"

    # 5. Upload the Parquet files, then the manifest last.
    uploaded: list[str] = []
    try:
        for object_name, data, entry in files:
            storage.put_bytes(
                SILVER_LAYER,
                object_name,
                data,
                content_type=PARQUET_CONTENT_TYPE,
                metadata={
                    "source": SOURCE,
                    "entity": SILVER_ENTITY,
                    "run-id": run_id,
                    "dataset": entry["name"],
                    "sha256": entry["sha256"],
                },
            )
            uploaded.append(object_name)

        # The manifest may be stored even if its upload reports an error
        # (e.g. timeout), so include it in cleanup.
        uploaded.append(manifest_name)
        storage.put_bytes(
            SILVER_LAYER,
            manifest_name,
            manifest_bytes,
            content_type=JSON_CONTENT_TYPE,
            metadata={"source": SOURCE, "entity": SILVER_ENTITY, "run-id": run_id},
        )
    except MinioStorageError as exc:
        # An object that already existed was not written by this run: never remove it.
        if isinstance(exc, MinioObjectExistsError) and uploaded and uploaded[-1] == manifest_name:
            uploaded.pop()
        # WRITE-ONCE EXCEPTION: remove only this run's objects of the incomplete run.
        leftover = storage.remove_objects(SILVER_LAYER, uploaded)
        cleanup_note = (
            f"Cleanup left {len(leftover)} object(s); the run has no manifest and is ignored."
            if leftover
            else "Incomplete run cleaned up."
        )
        raise SilverTransformationError(
            f"Silver run {run_id} failed: {exc} {cleanup_note}", run_id, leftover
        ) from None

    return SilverTransformationResult(
        run_id=run_id,
        ingest_date=ingest_date.isoformat(),
        bucket=bucket,
        prefix=prefix,
        object_names=[object_name for object_name, _, _ in files],
        manifest_object_name=manifest_name,
        row_counts={name: len(table) for name, table in tables.items()},
        source_batch_ids=[source.batch_id for source in sources],
        skipped_incomplete_batches=incomplete,
        rejected=manifest["rejected"],
    )


if __name__ == "__main__":
    # Usage: python -m spotifypulse.silver_transformation YYYY-MM-DD
    # Reads Bronze, writes one new Silver run. Never prints credentials.
    if len(sys.argv) != 2:
        sys.exit("Usage: python -m spotifypulse.silver_transformation YYYY-MM-DD")
    try:
        requested_date = date.fromisoformat(sys.argv[1])
    except ValueError:
        sys.exit(f"Invalid date {sys.argv[1]!r}; expected YYYY-MM-DD.")

    silver = transform_bronze_to_silver(MinioStorage.from_config(), requested_date)
    print(f"Silver run {silver.run_id} for ingest_date={silver.ingest_date}")
    print(f"Source Bronze batches: {', '.join(silver.source_batch_ids)}")
    if silver.skipped_incomplete_batches:
        print(f"Skipped incomplete batches: {len(silver.skipped_incomplete_batches)}")
    print(f"Bucket: {silver.bucket}")
    for object_name in [*silver.object_names, silver.manifest_object_name]:
        print(f"  {object_name}")
    print("Rows: " + ", ".join(f"{name}={count}" for name, count in silver.row_counts.items()))
    print(f"Rejected: {silver.rejected or 'none'}")
