# Atlas Engine / ATF-1

Custom experimental table-format engine and lakehouse governance workspace for **Project 10**. ATF-1 implements a Parquet-backed transactional table layer over S3-compatible object storage, a PostgreSQL 16 catalog, optimistic concurrent commits, snapshots/time travel, schema evolution, compaction with measured savings, DuckDB query execution, lineage DAG & impact analysis, quality rules & statistical anomaly detection, column masking / policy-as-code, active-snapshot erasure propagation & verification, and team cost showback.

> **Scope note:** `source/druvex-atlas` is a **separate** reference stack (*OpenLakehouse*, using Apache Iceberg/Polaris/Trino/Kafka). It is not integrated with `atlas-engine-dev`.

## Running on Docker (Active Local Stack)

The active workspace runs as three containers on `atlas-submission-network`:

| Container | Image | Port | Purpose |
|---|---|---|---|
| `atlas-submission-web` | `atlas-submission-web:local` | `127.0.0.1:19821` | REST API, DuckDB engine, migrations, web UI |
| `atlas-submission-storage` | `atlas-submission-storage:local` | `127.0.0.1:19000` (alias `storage`) | S3-compatible object storage with `If-None-Match` CAS |
| `atlas-submission-postgres` | `postgres:16-alpine` | internal `5432` | Authoritative catalog, transactions, lineage & governance |

Open **http://127.0.0.1:19821** (local demo credentials are configured in the ignored `.env` / `web.local.env` files).

### Seeding 20M+ real ATF-1 rows

```bash
docker exec atlas-submission-web python -m atlas.seed_demo
```

The vectorized DuckDB → PyArrow seeder commits **20,531,500 real ATF-1 ZSTD Parquet rows** across 7 tables (~158.5 MiB active Parquet, ~8.9× smaller than the raw PostgreSQL `demo_scale_20m` heap):

- `Ingestions / Ingestions`: 20,000,000 rows · V1 · 80 files · 151.31 MiB
- `Retail Analytics / Online Orders`: 185,000 rows · V2 · 2 files · 2.55 MiB (V1 = 150,000 for time travel)
- `Customer 360 / Customer Profiles`: 120,000 rows · V1 · 1 file · 1.66 MiB
- `Customer Scales / Customer Scales`: 100,000 rows · V1 · 1 file · 1.49 MiB
- `Digital Operations / Customer Events`: 100,000 rows · V1 · 1 file · 1.24 MiB
- `Platform Telemetry / Small File Telemetry`: 24,000 rows · V1 · 12 files · 0.21 MiB (ready for compaction)
- `Anomalies / Anomalies`: 2,500 rows · V1 · 1 file · 0.04 MiB

## Platform UI Navigation

- **Analytics & Overview** — KPI strip, live system health & tech-stack probes, quick-action launchers, query volume & latency trends, daily verified bytes scanned, transaction outcomes donut, cost showback per team, rows-by-table & file-size histograms, interactive lineage DAG, recent audit feed, and table health matrix.
- **Data Catalog** — Real-time cross-dataset search with row/size/quality/policy/hold badges.
- **Governance Hub** — Quality rules & anomaly detection, column policies & policy-as-code JSON bundle editor, interactive lineage graph & impact modal, erasure requests with client-side SHA-256 hashing and **Execute & Verify**, and team cost showback.
- **Scale & Storage** — ZSTD Parquet vs PostgreSQL compression chart, file-size histogram, and one-click **Compact & measure** for fragmented tables.
- **DuckDB Lab & Health** — 1-click DuckDB benchmark (rows/s, MiB/s), time-travel diff, optimistic concurrency conflict check, and live container/database runtime diagnostics (RSS, disk free, PG buffer cache hit ratio).

## API Surface

Base path: `/api/atlas/v1` (aliases also mounted at `/api/...`).

- `POST /api/ingest` — bounded inline CSV/JSON append staging
- `POST /api/cdc` — Debezium-style CDC envelope ingestion into atomic ATF-1 commits
- `GET /api/tables/{id}?asOf=...` — table metadata & time-travel lookup (`asOf` or `revision`)
- `POST /api/query` — structured, policy-enforced, snapshot-pinned DuckDB query
- `GET /api/atlas/v1/catalog/search?q=...` — cross-dataset search
- `GET /api/atlas/v1/analytics/overview?days=30` — platform metrics & charts payload
- `GET /api/atlas/v1/system/health` — live PostgreSQL, S3, DuckDB, Parquet, ATF-1 & runtime probes
- `GET /api/atlas/v1/governance/summary` — consolidated quality, anomalies, policies, lineage, erasure & usage
- `POST /api/policies` & `POST /api/atlas/v1/policies/bundle` — column masking / policy-as-code
- `GET /api/lineage/{id}/impact` — downstream recursive impact graph
- `GET /api/atlas/v1/quality/anomalies` — statistical drift & failed-rule anomaly detector
- `POST /api/erasure` & `POST /api/atlas/v1/erasure/{id}/execute` — hold + active-snapshot rewrite & verification
- `POST /api/tables/{id}/compact` — compaction returning before/after files, bytes, `%` reduction, and elapsed ms
- `POST /api/atlas/v1/lab/benchmark`, `GET /api/atlas/v1/lab/time-travel-diff`, `POST /api/atlas/v1/lab/conflict-demo` — interactive engine labs

For full requirement traceability and honest dev-vs-production status, see [docs/PROJECT10_IMPLEMENTATION_STATUS.md](docs/PROJECT10_IMPLEMENTATION_STATUS.md). Also see [docs/ATF-1.md](docs/ATF-1.md), [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), and [docs/ACCEPTANCE.md](docs/ACCEPTANCE.md).
