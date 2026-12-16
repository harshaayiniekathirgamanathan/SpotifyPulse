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
Raw data stored exactly as received. *(TBD: file format, naming and
partitioning)*

### Silver (`spotifypulse-silver`)
Cleaned, deduplicated, correctly typed data. *(TBD: validation rules)*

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
