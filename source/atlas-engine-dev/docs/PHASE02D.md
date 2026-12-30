# Phase 02D — ATF-1 snapshot and manifest engine
Acceptance: passed for isolated append snapshot preparation and metadata reconstruction. No publication of retained benchmark data.

## Implementation
Canonical UTF-8 JSON, sorted keys, compact separators, finite values, SHA-256 over exact bytes; format_version=1. Conditional immutable-object creation using existing Objects.put_once, immediate readback against expected canonical bytes. Manifest documents contain ordered file descriptors, row/file counts, schema IDs and statistics. Snapshot documents contain ordered manifest references, table/schema IDs, parent snapshot, proposed revision, operation and totals. Prepared documents deliberately omit committed_at: the authoritative PostgreSQL commit timestamp belongs to the future atomic publication step. Revision-zero empty snapshots are catalog-only; independent schema-document serialization remains for schema evolution. No claim of hardware WORM.

Migration 003_snapshots creates snapshot_preparations and prepared_manifests. Preparation verifies transaction ownership, STAGED/READY states, expiry and base revision, staged counts, parent inventory, file hashes and Parquet footers. Manifests segment at <=1000 entries and approximately 1 MiB encoded target; documents bounded to 8 MiB, aggregate encoded inventory budget 32 MiB, at most 10,000 file references. Budget is not a hard RSS guarantee. New metadata objects are written before short PostgreSQL registration; current table pointers and commit records are untouched. Repeat preparation returns existing verified candidate, concurrent preparers converge on one registered candidate; losing attempts may leave unregistered objects. No GC yet.

Reconstruction validates canonical bytes against catalog descriptors, checks ordered links, counts, duplicate IDs, parent and staged inventory. Committed historical reconstruction requires existing committed catalog entry, matching commit record and COMMITTED transaction. Tests seed committed records only in disposable test database; this is NOT a production commit protocol. Metadata reconstruction does not rescan every Parquet byte on each invocation; preparation verifies bytes and query-time data reads must also verify them. Current scope append only, no restore/asOf API, schema evolution, commit protocol, retention or erasure yet.

## Evidence
92 combined tests passed in 12.38s (17 new, 75 prior). Tests cover canonical serialization, segmented inventory, missing/corrupted snapshot and manifest objects, missing data files, ownership, expiry, stale parent, invalid stage totals, concurrent preparation, historical references and preservation of old snapshots. Migration 003 applied and repeat succeeded; downgrade/re-upgrade and failed migration rollback verified in disposable test DB in regression suite. Pre-migration pg_dump checksum verified, not independently restored this phase.

Existing three benchmark datasets prepared without publication:
10,000 rows / 1 data file / 1 manifest / 0.098s prepare+reconstruct;
100,000 / 1 / 1 / 0.090s;
1,000,000 / 4 / 2 / 0.137s.
Total 1,110,000 staged rows, six Parquet files verified, four manifest documents, three snapshot documents. Subsequent independent runner reconstructed identical candidate IDs and descriptors. Single-run local measurements, not commit latency. Zero committed rows, zero commit records, max current table revision 0, all three transactions remain STAGED. Expiry still applies for future publication; do not bypass it.

## Isolation
All 23 pre-existing non-Atlas containers retained identity, including 13 live Lakehouse containers. Live health 7/7. No client or live Lakehouse modifications; individual client endpoint availability not tested. Existing Atlas caps and private network retained. Evidence in evidence/phase02d-*. Backup /var/backups/atlas-dev-phase02d/pre-migration.dump. Local commit only. Phase 02E must implement actual atomic publication, stale-commit rejection, idempotent outcome recovery, state transitions and crash/concurrency tests before exposing prepared data.
