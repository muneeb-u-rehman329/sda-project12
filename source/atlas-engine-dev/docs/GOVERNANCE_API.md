# Project 10 governance API

Private development API prefix: `/api/atlas/v1`. Requests require the existing session cookie, same-origin check, and CSRF header on POST. Only editor accounts can mutate governance metadata. Resource IDs are UUIDs; lineage/policy fields use stable integer field IDs.

## Ingestion

`POST /ingest` accepts `{table_id, format, data, key, expected_revision}`. `format` is `csv` or `json`. It stages an append (max 2 MiB request, max 5,000 rows) and returns 202 with a transaction. It does not publish automatically; use the transaction prepare and commit routes. This is a convenience endpoint, not the chunked background ingestion workflow or CDC transport.

## Lineage

`POST /lineage` accepts `{source_table_id, source_snapshot_id, target_table_id, target_snapshot_id, field_mapping}`. Each mapping item is `{source_field_id, target_field_id}`. Cycles, cross-owner references, missing snapshots, and duplicate field mappings are rejected. `GET /lineage/{table_id}/impact` returns downstream tables and edges. Edges are explicit declarations; automatic SQL column-lineage extraction is not provided.

## Quality

`POST /quality/rules` accepts `{table_id, name, kind, field_id?, threshold?}`. Supported kinds: `not_null` (maximum null rows), `unique` (maximum duplicate non-null rows), `min_value`, `max_value`, and `row_count_change_pct` (absolute percent difference from the immediately preceding snapshot). Rules execute against a pinned snapshot.

`POST /quality/run` accepts `{table_id, snapshot_id?}`. It persists per-rule measurements, an overall result, and alert rows for failures. `GET /quality/rules?table_id=...`, `/quality/runs?table_id=...`, and `/quality/alerts?table_id=...` read those records. Alert delivery (email/webhook/queue) and learned anomaly baselines are not implemented.

## Column policies

`POST /policies` accepts `{table_id, field_id, principal, action}` where action is `deny`, `null`, or `redact`. Policies match the authenticated username exactly. Denied columns are inaccessible; masked columns can only be directly projected, not filtered, sorted, grouped, or aggregated. The enforcement applies to the structured query API, not direct administrative access to PostgreSQL/object storage. `GET /policies?table_id=...` lists rules.

## Privacy requests

`POST /erasure` accepts `{table_id, field_id, subject_fingerprint}`. The fingerprint must be SHA-256 hex; raw subject values are not accepted. The API computes downstream impact, stores the request, and blocks queries for every impacted table. `GET /erasure/{request_id}` reads status. **No physical rewrite/purge or verification worker exists**; requests remain pending and are never reported as complete. This is an access hold, not regulatory erasure.

## Usage

`GET /usage?from=...&to=...` returns up to 31 days of per-team query usage. The cost estimate uses environment-configured rates for verified bytes and wall-clock query duration. It is not cloud/provider billing or measured CPU accounting. Each query writes an application audit event and an immutable usage row; no tamper-proof external audit sink is configured.
