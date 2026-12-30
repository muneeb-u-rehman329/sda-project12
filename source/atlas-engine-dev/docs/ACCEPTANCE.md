# Acceptance plan
02A: provision independent database/storage; prove no published ports, no shared live network, unique named volumes and configured runtime limits; real database commit, rollback, visibility, constraint, object missing/roundtrip checksum, Parquet roundtrip, isolated DNS, nonroot/read-only runner; container recreation and independent persistence verification; document limits and confirm live health. No claim of engine correctness yet.
02B–02J minimum 100 engine acceptance cases (additional to 02A smoke tests): data model/schema 10; Parquet/integrity 10; lifecycle 12; manifest/snapshot 12; concurrency 12; historical/restore 8; evolution 8; crash/recovery 10; compaction/GC 8; API/permissions 6; browser 4. Record unique test IDs, expected/observed, actual command, code revision and environment. Not a pass until evidence exists.
Critical scenarios: true competing database sessions synchronized by barrier; stale commit rejected; idempotency identical request and payload mismatch; pre/post-commit crash; missing object; old snapshot schema rename/add; copy-on-write multiset comparison; GC versus reader/transaction race; invalid path/role rejected. Isolate destructive tests.
Scale milestones 10k,100k,1M custom engine rows for 02J; 10M+ and 100M in Phase 14. Existing Iceberg sample data does not count. Targets (not results): metadata p95 <=200ms, commit metadata <=250ms excluding object upload, warm 1M filtered query <=1s, aggregation <=3s, 10 writers, zero lost/duplicate accepted transactions, recovery <=60s. Record cold/warm, sample size, CPU/RAM, object bytes, failure conditions. No stress on client network.
Phase 02A gate: actual smoke and persistence tests pass; isolation config verified; specification and reproducible harness saved. Phase 02 production integration gate requires all 100 engine cases, security closure and measured resource budget.

# Current Status
- 02A: Provisioning of independent database/storage is in progress. Initial smoke tests have been executed with the following results:
  - No published ports: **Confirmed**
  - No shared live network: **Confirmed**
  - Unique named volumes: **In Progress**
  - Configured runtime limits: **Pending**
  - Real database commit: **Pending**
  - Rollback: **Pending**
  - Visibility: **Pending**
  - Constraint verification: **Pending**
  - Object missing/roundtrip checksum: **Pending**
  - Parquet roundtrip: **Pending**
  - Isolated DNS: **Pending**
  - Nonroot/read-only runner: **Pending**
  - Container recreation: **Pending**
  - Independent persistence verification: **Pending**
  - Document limits: **Pending**
  - Live health confirmation: **Pending**

- 02B–02J: Minimum 100 engine acceptance cases have been identified. Additional to 02A smoke tests, the following have been completed:
  - Data model/schema: **Pending**
  - Parquet/integrity: **Pending**
  - Lifecycle: **Pending**
  - Manifest/snapshot: **Pending**
  - Concurrency: **Pending**
  - Historical/restore: **Pending**
  - Evolution: **Pending**
  - Crash/recovery: **Pending**
  - Compaction/GC: **Pending**
  - API/permissions: **Pending**
  - Browser: **Pending**

# Verification
All tests and provisions in the Acceptance Plan will be verified through the following methods:
- Automated testing frameworks for engine acceptance cases.
- Manual verification for critical scenarios.
- Performance benchmarking tools for scale milestones.
- Resource monitoring during Phase 02 production integration.
- Security audits and closure reports.
- Documentation review for specification and reproducible harness.
