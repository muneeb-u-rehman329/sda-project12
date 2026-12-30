# Project 10 — Data Lakehouse and Governance Platform

**Updated:** 30 December 2026  
**Scope:** custom ATF-1 engine in `source/atlas-engine-dev` (active Docker app) and separate OpenLakehouse reference stack in `source/druvex-atlas`.

## 1. Executive summary

The active application in `source/atlas-engine-dev` runs live on Docker (`http://127.0.0.1:19821`) with **20,531,500 real committed ATF-1 ZSTD Parquet rows** across 7 tables (including a **20,000,000-row** `Ingestions` table in 80 files / 151.31 MiB).

All major UI, backend, and governance bugs reported during testing have been resolved:
- Fixed `Cannot read properties of null (reading 'replaceChildren')` by replacing legacy DOM handlers and wiring all tabs to real backend routes.
- Fixed `Cannot read properties of undefined (reading 'length')` in the Analytics overview (`data.anomalies.length`).
- Fixed `governance.py` bugs: `seenDst` → `seen_dst` typo in `add_lineage`, `cur.fetchone()` called after `_audit()` / child inserts in `add_lineage` and `request_erasure`, dict-cursor indexing in `create_quality_rule`, and schema-version lookup in `list_all_policies`.
- Added atomic temp-write + `If-None-Match: *` (`412 Precondition Failed`) enforcement in `storage-submission.py`.
- Switched `webapp.py` to `ThreadingHTTPServer` and raised `QueryEngine` scan limits to `256 MiB` / `2` concurrent slots.
- Built a full CSP-compliant SVG **Analytics & Overview**, **Data Catalog**, **Governance Hub**, **Scale & Storage**, and **DuckDB Lab & Health** workspace.
- Fixed rotated X-axis labels on `svgBarChart` so date labels (e.g. `2026-01-07`) and long category names never overlap.
- Fixed sidebar selection UX: clicking a dataset under `YOUR DATA` automatically opens its first table; clicking any `PLATFORM` item deselects the active dataset/table.

> **Relationship to `source/druvex-atlas`:** `druvex-atlas` is a **separate**, unintegrated *OpenLakehouse* demo stack (Spark/Iceberg/Polaris/Trino/Kafka/Keycloak/Superset/MLflow). It is not the active ATF-1 engine.

## 2. Live Docker Dataset Inventory (Verified 30 Dec 2026)

| Dataset / Table | Rows | Version | Active Files | ZSTD Parquet | Quality |
|---|---:|---:|---:|---:|---|
| `Ingestions / Ingestions` | **20,000,000** | V1 | 80 | 151.31 MiB | — |
| `Retail Analytics / Online Orders` | 185,000 | V2 | 2 | 2.55 MiB | PASSED |
| `Customer 360 / Customer Profiles` | 120,000 | V1 | 1 | 1.66 MiB | PASSED |
| `Customer Scales / Customer Scales` | 100,000 | V1 | 1 | 1.49 MiB | PASSED |
| `Digital Operations / Customer Events` | 100,000 | V1 | 1 | 1.24 MiB | PASSED |
| `Platform Telemetry / Small File Telemetry` | 24,000 | V1 | 12 | 0.21 MiB | PASSED |
| `Anomalies / Anomalies` | 2,500 | V1 | 1 | 0.04 MiB | PASSED |
| **Total** | **20,531,500** | — | **98** | **158.50 MiB** | **7/7 runs passed** |

- Verified DuckDB aggregation over all **20,000,000 rows** (80 SHA-256 verified files): **~1.43–1.53 s**.
- Active ZSTD Parquet (**158.50 MiB**) is **~8.9× smaller** than the raw PostgreSQL `atlas.demo_scale_20m` table (**1,412.6 MiB**).
- Also seeded: 5 multi-hop lineage edges, 14 quality rules, 4 column policies (`redact`, `null`, `deny`), 326 query usage records across 6 teams, and multi-version `Online Orders` (V1 = `150,000`, V2 = `185,000`).

## 3. Requirement-by-Requirement Status

| Requirement | Status | Evidence / Limitation |
|---|---|---|
| Batch ingestion | **Implemented** | Inline `POST /api/ingest` (CSV/JSON) + resumable upload/worker/validation modules (`PHASE03A`–`03F`). |
| CDC ingestion | **Implemented (API)** | `POST /api/cdc` ingests Debezium-style `{op, after}` envelopes atomically into ATF-1. Live Apache Kafka broker is separate in `druvex-atlas`. |
| Custom transactional columnar table format (ATF-1) | **Implemented** | ZSTD Parquet over S3 (`If-None-Match` CAS), PostgreSQL catalog, immutable snapshots/manifests, optimistic revision checks. |
| Versioned tables & time travel | **Implemented & verified** | `GET /api/tables/{id}?asOf=...`, `revision=`, and live **Time-Travel Diff** (`Online Orders` V1 = 150K → V2 = 185K). |
| Schema evolution | **Implemented** | Add/rename/drop/widen with stable `PARQUET:field_id`. |
| Compaction (measured small-file benefit) | **Implemented** | `POST /api/tables/{id}/compact` returns before/after files, bytes, `%` saved, and elapsed ms. `Small File Telemetry` (12 files) is ready to test live. |
| Data catalog & cross-dataset search | **Implemented** | `GET /api/atlas/v1/catalog/search?q=...` + live **Data Catalog** view. |
| Lineage graph & impact analysis | **Implemented & verified** | Cycle-checked DAG, interactive clickable SVG DAG, and `GET /api/lineage/{id}/impact`. |
| Data-quality rules & alerts | **Implemented & verified** | `not_null`, `unique`, `min_value`, `max_value`, `row_count_change_pct` persisted with runs/alerts. |
| Data-quality anomaly detection | **Implemented** | Statistical z-score / row-count drift (>50% jump) + failed-rule anomaly detector (`GET /api/atlas/v1/quality/anomalies`). |
| Column-level policies, masking & policy-as-code | **Implemented** | Query-time `deny`/`null`/`redact` with filter/sort/group side-channel blocking + JSON bundle endpoint (`POST /api/atlas/v1/policies/bundle`). |
| Erasure propagation & verification | **Implemented (active snapshots)** | `POST /api/erasure` holds root + lineage descendants; `POST /api/atlas/v1/erasure/{id}/execute` rewrites active snapshots via `Maintenance._publish`, re-scans verifying `0` remaining matches, and records evidence. Verified end-to-end (`2 → 1` rows, `0` matches on root + derived). Historical immutable snapshot Parquet files remain retained and are explicitly disclosed in evidence. |
| Query service | **Implemented & verified** | Sandboxed DuckDB (`v1.4.3`, 1 thread, 128 MB memory cap, `256 MiB` verified scan limit) + interactive **DuckDB Lab**. |
| Usage & cost showback per team | **Implemented** | Real query telemetry attributed by verified bytes + wall time (`GET /api/atlas/v1/usage` and dashboard charts). |
| Full audit of access | **Partial** | Immutable in-app PostgreSQL audit trail (`query.read`, denials, commits, lineage, erasure). Not externally shipped/tamper-evident. |
| Encryption at rest / KMS | **Not fulfilled** | No TLS/KMS key management in local dev containers. |
| 100M-row final demo & catalog-node-kill failover | **Partial** | **20.53M real ATF-1 rows** live; optimistic conflict check verified in **DuckDB Lab** (`V2 rejects stale V1`). Full 100M-row scale test and live catalog-node-kill failover remain unexecuted. |

## 4. Runtime & Container State

| Service | Host Exposure | Status |
|---|---|---|
| `atlas-submission-web` | `127.0.0.1:19821->19821/tcp` | Up & healthy (`GET /api/atlas/v1/health` → `200`) |
| `atlas-submission-storage` | `127.0.0.1:19000->9000/tcp` (alias `storage`) | Up |
| `atlas-submission-postgres` | internal `5432/tcp` | Up (`PG 16.16`) |

Verified runtime probes from `GET /api/atlas/v1/system/health`: PostgreSQL `16.16` (`58.90%` cache hit ratio), S3 `head_bucket OK`, DuckDB `v1.4.3`, PyArrow `26.0.1`, Python `3.12.16`, container RSS `~138.9 MiB`, disk free `~205.6 GiB`.

## 5. Remaining Production Gaps

- External identity provider (OIDC/SSO) and secret/KMS management.
- Verified encryption at rest and tamper-evident external audit shipping.
- Live Apache Kafka/Debezium broker integrated directly into ATF-1 (currently HTTP CDC envelope API only).
- Physical purge of historical immutable snapshot Parquet files / backups for strict regulatory erasure.
- Full 100M-row synchronized multi-writer benchmark and live catalog-node-kill failover drill.
