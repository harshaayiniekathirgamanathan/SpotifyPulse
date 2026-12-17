# Architecture

> Status: outline. Sections will be filled in as each phase is built.

## Overview

SpotifyPulse keeps data in two separate places:

| Component          | Technology | Holds                                                   |
|--------------------|------------|---------------------------------------------------------|
| **Data lake**      | MinIO      | Bronze, Silver and Gold layer files (medallion layers)  |
| **Data warehouse** | PostgreSQL | Structured analytical tables in a star schema           |

## Data flow

```
                        ┌──────────────── MinIO data lake ────────────────┐
 Sources                │  Bronze            Silver            Gold       │    PostgreSQL           Reporting
┌───────────────────┐   │ ┌──────────┐     ┌──────────┐     ┌──────────┐  │   ┌────────────────┐   ┌──────────┐
│ Batch files       │──►│ │ Raw,     │ ──► │ Cleaned, │ ──► │ Curated, │  │──►│ Data warehouse │──►│ Power BI │
│ Streaming sim (Py)│──►│ │ as-is    │     │ validated│     │ business │  │   │ (star schema)  │   │          │
└───────────────────┘   │ └──────────┘     └──────────┘     └──────────┘  │   └────────────────┘   └──────────┘
                        └─────────────────────────────────────────────────┘
```

## Ingestion

- **Batch ingestion:** loads source files into the Bronze layer. *(TBD)*
- **Streaming simulation:** a Python process sends listening events in small
  increments into the Bronze layer. *(TBD)*

## Data lake layers (MinIO)

### Bronze (`spotifypulse-bronze`)
Raw data stored exactly as received.

**Layout (Spotify track search):**
```
source=spotify_api/entity=track_search/ingest_date=YYYY-MM-DD/batch_id=<uuid>/
    page-0001.json   # one Spotify API response, unchanged
    page-0002.json
    manifest.json    # written last: query, market, timestamps, page count, SHA-256 per page
```

**Bronze rules:**
1. **Write-once.** Bronze objects are never overwritten or changed. Every
   ingestion creates a new batch with a new `batch_id`.
2. **A batch is complete only if `manifest.json` exists.** Batch folders
   without a manifest are ignored.
3. **The only permitted deletion:** if an ingestion fails before its manifest
   is written, the objects that the same run already uploaded are removed
   (best-effort cleanup of an incomplete batch). Completed batches are never
   deleted.
4. **Verify before processing.** Before Silver reads a batch, the manifest
   structure is validated and every page's size and SHA-256 checksum are
   checked (`load_verified_batch()` in `bronze_ingestion.py`).

### Silver (`spotifypulse-silver`)
Cleaned, deduplicated, correctly typed data in Parquet, produced by
`silver_transformation.py` from all complete, verified Bronze batches of one
ingest date.

**Layout:**
```
source=spotify_api/entity=tracks/ingest_date=YYYY-MM-DD/run_id=<uuid>/
    tracks.parquet          # PK track_id
    artists.parquet         # PK artist_id
    albums.parquet          # PK album_id
    track_artists.parquet   # PK track_id + artist_id (artist_position from 1)
    _manifest.json          # written last: source batches, row counts, rejected rows, SHA-256 per file
```

**Silver rules:**
1. **Write-once, one folder per run.** Each run writes to a new `run_id`
   folder. Re-running for the same date (e.g. after new Bronze batches
   arrive) creates a new run and keeps previous outputs.
2. **A run is complete only if `_manifest.json` exists.**
3. **The only permitted deletion:** objects of a run that failed before its
   manifest was written (same rule as Bronze).
4. **Bronze is verified before use** and never modified.
5. **No invented values.** Missing fields become null; rows without a
   primary key are counted as rejected in the manifest and remain in Bronze.
6. **De-duplication keeps the latest occurrence** (ordered by Bronze
   `ingested_at`, page, item). A track's artists come from the same
   occurrence as the kept track.

### Gold (`spotifypulse-gold`)
Business-ready, curated datasets prepared for loading into the warehouse.
*(TBD: datasets)*

## Data warehouse (PostgreSQL)

A separate analytical database. Its fact and dimension tables follow a
**star schema** and are loaded from the Gold layer. *(TBD: facts, dimensions,
grain)*

## Reporting
Power BI connects to the star schema tables in PostgreSQL. *(TBD)*

## Out of scope
Kafka, Airflow, Spark/PySpark, dbt, Databricks and cloud services are not part
of this project.
