# Project 10 Documentation

**Updated:** 30 December 2026

## Purpose

This document is the navigation and scope index for the private Atlas Engine and OpenLakehouse implementations. The repository combines a custom table-format engine, a separate lakehouse demonstration, governance APIs and Docker-based development infrastructure.

## Project overview

The target enterprise platform ingests batch and change-data-capture data, stores versioned columnar tables, maintains catalog and lineage metadata, runs data-quality checks, applies column policies and masking, processes erasure requests, serves governed queries and reports usage and cost.

## Implementation locations

- `source/atlas-engine-dev` — custom ATF-1 engine, Python services, PostgreSQL, RustFS/S3 storage, DuckDB query, migration and tests.
- `source/druvex-atlas` — separate OpenLakehouse application and Iceberg-oriented demonstration stack.
- `persistent-data/volumes` — persistent local Docker volumes for database, catalog and object data.
- `source/atlas-engine-dev/docs/evidence` — evidence is in `source/atlas-engine-dev/evidence/`.

## Folder structure

```text
Druvex-Atlas-and-Lakehouse/
├── manifest.json
├── persistent-data/
│   └── volumes/
│       ├── atlas-dev_metadata/
│       ├── atlas-dev_objects/
│       ├── lakehouse-durable_catalog-db/
│       ├── openlakehouse_keycloak-data/
│       ├── openlakehouse_minio-data/
│       ├── openlakehouse_postgres-data/
│       └── openlakehouse_redis-data/
└── source/
    ├── atlas-engine-dev/
    │   ├── compose.yml
    │   ├── compose.web.yml
    │   ├── compose.worker.yml
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── migrations/
    │   ├── src/atlas/
    │   ├── tests/
    │   ├── evidence/
    │   └── docs/
    └── druvex-atlas/
        ├── backend/
        ├── frontend/
        ├── infra/
        ├── docs/
        ├── compose.catalog-durable.yml
        ├── compose.local.yml
        └── docker-compose.yml
```

## Core technologies

| Technology | Role |
|---|---|
| Python | Catalog, REST API, ingestion, query, transactions, governance and maintenance implementation |
| PostgreSQL | Durable metadata catalog and optimistic transaction coordination |
| RustFS / S3 API | Object storage for Parquet data and immutable metadata |
| Apache Parquet | Versioned columnar table files |
| DuckDB | Structured in-process query execution |
| Docker Compose | Isolated local runtime and test environment |
| Kafka / Debezium | OpenLakehouse change-data-capture demonstrations |
| Apache Spark | OpenLakehouse transformation/processing demonstration |
| Apache Iceberg / Polaris | OpenLakehouse catalog/table-format demonstration |
| Trino | OpenLakehouse SQL query demonstration |
| pytest | Engine, API and infrastructure tests |

## Architecture documents

- [`ARCHITECTURE.md`](ARCHITECTURE.md) — service boundaries and runtime isolation.
- [`ATF-1.md`](ATF-1.md) — normative ATF-1 invariants and object layout.
- [`WEB_API.md`](WEB_API.md) — private Atlas REST API and structured-query contract.
- [`GOVERNANCE_API.md`](GOVERNANCE_API.md) — lineage, quality, policy, erasure and usage routes.
- [`ACCEPTANCE.md`](ACCEPTANCE.md) — acceptance test plan and required performance gates.

## Phase documents

The `PHASE02*` and `PHASE03*` files record implementation milestones from isolated infrastructure through ingestion, uploads, workers, query and governance foundations. These documents are historical evidence; a phase entry is not a production claim unless the listed acceptance evidence exists.

## Requirement fulfillment index

| Area | Fulfillment |
|---|---|
| Batch ingestion | Partial |
| CDC/Kafka | Partial and separate |
| Transactional columnar format | Implemented in ATF-1 |
| Snapshots/time travel | Implemented |
| Schema evolution | Implemented with bounds |
| Compaction | Implemented; benefit not measured |
| Catalog/search | Catalog partial; search missing |
| Lineage/impact | Manual edges implemented; extraction missing |
| Quality checks/alerts | Fixed rules implemented; delivery/anomaly detection missing |
| Column policy/masking | Structured-query enforcement partial |
| Erasure | Access hold only; physical purge missing |
| Query service | Bounded implementation |
| Usage/cost | Estimated team attribution |
| Encryption/audit | Encryption unverified; audit not tamper-evident |
| 100M/concurrency/failure demos | Not demonstrated |

## Docker

Validated command:

```bash
cd source/atlas-engine-dev
docker compose -f compose.yml -f compose.web.yml up --build -d
```

The last attempt did not start because Docker Hub authorization for the pinned PostgreSQL and RustFS images timed out. Existing paused `trialrun-*` containers were not changed.

## Status reports

- [`PROJECT10_IMPLEMENTATION_STATUS.md`](PROJECT10_IMPLEMENTATION_STATUS.md) — detailed Markdown status.
- [`PROJECT10_STATUS.html`](PROJECT10_STATUS.html) — formatted browser and print report.
- [`PROJECT10_STATUS.pdf`](PROJECT10_STATUS.pdf) — printable PDF export.

## Interpretation rule

Route, table, migration or API presence is evidence of implemented code, not production compliance. Final status may advance only after tests, scale evidence, security controls and independent verification are retained.