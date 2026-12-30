# Private Atlas web API
Base /api/atlas/v1. All responses JSON, except static UI. Requests from permitted localhost Host only. POST uses application/json, exact matching HTTP Origin and X-Atlas-CSRF from login or /me, except login. Session cookie managed by browser. Viewer can only query/read/sign out. Editor is owner-scoped, not a global admin.

| Method | Route | Purpose |
|---|---|---|
| GET | /health | DB and object bucket readiness |
| POST | /login | username, access_code |
| GET | /me | username, role, csrf |
| POST | /logout | revoke session |
| GET/POST | /datasets | list/create (name) |
| GET/POST | /tables | list (?dataset=UUID); create (dataset_id,name,columns[{name,type,nullable}]) |
| GET | /tables/:id | metadata/current snapshot/columns/file count |
| GET | /tables/:id/columns?schema=UUID | historical columns |
| GET | /tables/:id/snapshots | version history |
| GET | /tables/:id/transactions | recent transactions |
| GET | /tables/:id/audit | recent audit events |
| POST | /tables/:id/upload | format csv or json, data, key, expected_revision; stages only |
| GET | /transactions/:id | status |
| POST | /transactions/:id/prepare | verify and prepare |
| POST | /transactions/:id/commit | publish |
| POST | /transactions/:id/abort | abort |
| POST | /transactions/:id/expire | evaluate expiry |
| POST | /transactions/:id/recover | interrupted write/outcome recovery |
| POST | /query | table_id, spec, optional one of revision/snapshot_id/as_of |
| POST | /tables/:id/schema | changes, key, expected_revision |
| POST | /tables/:id/compact | key, expected_revision |
| POST | /tables/:id/restore | snapshot_id, key, expected_revision |
| POST | /tables/:id/reconcile | {} only; dry run |

Structured query spec: select, filters, group_by, aggregates, sort, limit, offset. See query.py for precise allowlist. No arbitrary SQL or paths. Error classes: 401 unauthenticated, 403 role/origin/CSRF/host, 404 inaccessible, 409 conflict/integrity, 413 size limit, 415 content type, 422 validation, 429 capacity, 503 unavailable, 504 deadline. Upload request is bounded, not streaming large batch ingestion; empty CSV nullable field maps to null. Repeated upload with same payload and revision is deduplicated before current schema validation. New uploads validate against their base snapshot schema. Dataset/table creation returns 201. Failed stage cannot be overwritten; recover or new key. Restore is not erasure-safe until governance phase. No destructive GC route.
