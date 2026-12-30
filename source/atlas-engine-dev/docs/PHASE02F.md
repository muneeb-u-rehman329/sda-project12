# Phase 02F — snapshot-bound analytical queries
Acceptance: passed for isolated structured read-only query scope. No public API or production deployment.

## Implementation
QueryEngine resolves one owner-scoped committed snapshot by latest pointer, explicit UUID, revision, or timezone-aware as-of timestamp. Pins snapshot identity throughout read, verifies manifest documents and every referenced Parquet file (SHA-256, length, footer and exact Arrow schema). Staged files are invisible. Initial empty snapshots are typed empty relations. Mixed-schema reads intentionally rejected until Phase 02G.

Structured allowlist: projection, AND filters eq/ne/gt/gte/lt/lte/in/is_null/not_null, grouping, count/count_distinct/sum/avg/min/max, sort, limit and offset. Physical field identifiers generated from catalog; values bound as parameters; aliases are output labels only. Stable pagination within a pinned snapshot with projected-column tie breakers; identical projected rows indistinguishable. No arbitrary SQL, joins, external paths, URL access, arbitrary functions or extensions. DuckDB external access disabled except generated per-query directory, configuration locked, autoload/autoinstall disabled. Actual tests rejected filesystem read outside directory, ATTACH outside directory, and configuration re-enable. Owner scope requires trusted caller identity; no live authentication or column policy enforcement yet.

Limits: one concurrent query per process, 128 files, 128 MiB verified compressed input, 32 projected columns, 32 filters, 64 IN values, 1000 result rows, 1 MiB serialized row budget, offset <=1M, DuckDB one thread / 128 MB configured buffer limit / 32 MB spill budget. Existing 1536 MiB container cap and 256 MiB tmpfs. Default 15-second cooperative deadline, max 30s; DuckDB interrupt timer configured; short-deadline rejection tested, not hard wall-clock cancellation of blocking storage/DB calls. Process-local semaphore is not a distributed quota. Verified download reads entire referenced file even for selective queries; DuckDB EXPLAIN confirms projection and predicate pushdown on local Parquet, not network range pruning. No GC; future GC must coordinate reader protection. No new migrations.

## Evidence
145 pytest cases passed in 28.68s (34 new query tests plus 111 regression). Includes actual historical reads of revisions 0/1/2, timestamp selection, concurrent append during a pinned read, prepared snapshot rejection, missing and corrupted data, ownership, SQL injection inputs, DuckDB filesystem boundary, resource limit rejection, query plan pushdown. Timeout test uses an intentionally tiny deadline; active execution interruption not independently stress-tested.

63 real query benchmark executions: five repetitions of four workloads on each of three existing committed datasets, plus one revision-zero historical count for each. Median milliseconds (aggregate/count-distinct/sum, filter, group, sorted page):
10K: 48.017, 30.300, 61.738, 28.803.
100K: 72.857, 29.137, 30.865, 88.957.
1M: 384.445, 80.635, 95.651, 417.897.
1M sample maxima: 394.048, 85.593, 97.860, 455.359 ms respectively. All expected results verified, including counts/distinct counts/sums and five groups. Historical revision zero returns 0 for all tables; 1M table historical query 19.952 ms. Peak process RSS 185.93 MiB cumulative, excludes other processes. Measurements include metadata reconstruction, complete object downloads and hashing, query execution; repeated local runs, not controlled cold-cache runs, production load or statistically robust p95. All 1.11M committed rows across three tables preserved. No writes to committed data.

## Isolation
24/24 existing non-Atlas container IDs unchanged, 13/13 live Lakehouse containers unchanged, 7/7 live dependencies healthy. No individual client endpoint uptime test. Available memory 12883 MiB and disk 48G at final check. No external ports or remote Git publication. Evidence in evidence/phase02f-*. Next: schema evolution with stable field IDs and typed projections for older files. Production security closure, public APIs, restore, compaction, GC and 100M scale still pending.
