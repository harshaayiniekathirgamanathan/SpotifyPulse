# SpotifyPulse

An end-to-end music data engineering and data warehouse project.

## Overview

SpotifyPulse takes in music listening data and processes it in layers using
the **Medallion Architecture** in a MinIO data lake. It then loads the results
into a separate PostgreSQL data warehouse modelled as a **star schema**. Power
BI reports are built on top of the warehouse.

Data arrives in two ways:

- **Batch ingestion:** files are loaded on a schedule or on demand.
- **Streaming simulation:** a Python process sends listening events one at a
  time, the way a live stream would.

### Storage architecture

**Data lake: MinIO (object storage).** All three medallion layers are stored
as files:

| Layer  | Purpose                                      | Storage                       |
|--------|----------------------------------------------|-------------------------------|
| Bronze | Raw data, unchanged from the source          | MinIO (`spotifypulse-bronze`) |
| Silver | Cleaned, validated, consistently typed data  | MinIO (`spotifypulse-silver`) |
| Gold   | Business-ready, aggregated, curated datasets | MinIO (`spotifypulse-gold`)   |

**Data warehouse: PostgreSQL.** A separate analytical warehouse holds
structured fact and dimension tables in a **star schema**. Power BI reads
from these tables.

See [docs/architecture.md](docs/architecture.md) for details.

## Technology stack

| Area            | Technology  |
|-----------------|-------------|
| Language        | Python      |
| Data processing | Pandas      |
| Data lake       | MinIO (object storage: Bronze, Silver, Gold) |
| Data warehouse  | PostgreSQL (star schema) |
| Reporting       | Power BI    |
| Version control | Git         |

## Project structure

```
SpotifyPulse/
├── config/          # Project settings that aren't secret (settings.yaml)
├── docs/            # Project documentation
├── .env.example     # Template for environment variables and secrets
├── .gitignore
├── compose.yaml     # Local MinIO (Docker Compose)
├── requirements.txt
└── README.md
```

New folders (source code, SQL, tests) will be added as each phase is built.

## Configuration

- **Secrets and per-machine values** (credentials, hosts, ports) go in `.env`.
  Copy `.env.example` to `.env` and fill in your values. `.env` is never
  committed.
- **Settings that aren't secret** (bucket names, schema names) go in
  `config/settings.yaml`.

## Running MinIO locally

MinIO runs in Docker using the Chainguard MinIO image
(`cgr.dev/chainguard/minio`), because official `minio/minio` images are no
longer published. It needs Docker Desktop.

1. In `.env`, set `MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` (the secret must
   be at least 8 characters). These become the MinIO root login.
2. Start MinIO:

   ```powershell
   docker compose up -d
   ```

3. Open the web console at <http://localhost:9001> and log in with the same
   credentials. The S3 API that Python uses is at `localhost:9000`.

| Command                   | Effect                                               |
|---------------------------|------------------------------------------------------|
| `docker compose ps`       | Show container status                                |
| `docker compose logs -f`  | Follow MinIO logs                                    |
| `docker compose down`     | Stop MinIO; **data is kept** in the `minio_data` volume |
| `docker compose down -v`  | Stop MinIO and **delete all stored data**            |

Ports are bound to `127.0.0.1`, so MinIO is only reachable from this machine.
The buckets (`spotifypulse-bronze`, `spotifypulse-silver`, `spotifypulse-gold`,
defined in `config/settings.yaml`) will be created by a setup script in a
later step.

## Status

🚧 Initial setup: project structure and documentation only. No application
logic yet.
