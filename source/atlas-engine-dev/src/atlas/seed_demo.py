"""Provision a realistic, deterministic Atlas workspace with 20M+ real ATF-1 Parquet rows.

Uses vectorized DuckDB + PyArrow generation to write genuine ZSTD-compressed ATF-1
Parquet files with PARQUET:field_id metadata, SHA-256 verification, manifests,
snapshots, commit records, lineage DAG, quality rules/runs/alerts, masking policies,
and multi-team query usage history.
"""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import random
import tempfile
from uuid import uuid4

import duckdb
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from atlas.governance import Governance
from atlas.metadata import Catalog
from atlas.models import DataFile, FieldSpec, LogicalType
from atlas.parquet_storage import (
    MAX_FILES,
    MAX_OBJECT_BYTES,
    Objects,
    ParquetStager,
    Stats,
    arrow_schema,
    file_hash,
)
from atlas.transactions import Transactions


SCALE_ROWS = int(os.environ.get("ATLAS_SCALE_ROWS", "20000000"))
FILE_ROWS = 250000


def connect():
    return psycopg.connect(
        host=os.environ["ATLAS_DB_HOST"],
        dbname=os.environ.get("ATLAS_DB_NAME", "atlas_dev"),
        user=os.environ.get("ATLAS_DB_USER", "atlas_dev"),
        password=os.environ["ATLAS_DB_PASSWORD"],
        autocommit=True,
    )


def find_or_create_dataset(cat, name):
    for ds in cat.list_datasets():
        if ds.name == name:
            return ds
    return cat.create_dataset(name)


def find_or_create_table(cat, ds, name, fields):
    for table in cat.list_tables(ds.id):
        if table.name == name:
            return table
    return cat.create_table(ds.id, name, fields)


def stage_and_commit_rows(cat, objects, table, rows, key, file_rows=250000):
    rev = cat.get_table(table.id).revision
    tx = cat.begin(table.id, "append", key, {"demo_rows_key": key}, expected_revision=rev)
    if tx.state == "COMMITTED":
        return cat.get_snapshot(table.id)
    if tx.state == "OPEN":
        ParquetStager(cat, objects).stage(tx.id, rows, file_rows=file_rows)
    engine = Transactions(cat, objects)
    engine.snapshots.prepare(tx.id)
    engine.commit(tx.id)
    return cat.get_snapshot(table.id)


def stage_and_commit_ingestions_fast(cat, objects, table, total_rows, key, file_rows=FILE_ROWS):
    """Vectorized 20M-row ATF-1 Parquet writer using DuckDB -> PyArrow -> RustFS/Objects."""
    rev = cat.get_table(table.id).revision
    tx = cat.begin(table.id, "append", key, {"target_rows": total_rows, "file_rows": file_rows}, expected_revision=rev)
    if tx.state == "COMMITTED":
        return cat.get_snapshot(table.id)
    stager = ParquetStager(cat, objects)
    if tx.state == "OPEN":
        stager._reserve(tx.id)
        columns = cat.columns(table.id, table.current_schema_id)
        schema = arrow_schema(columns, table.id, table.current_schema_id)
        objects.ensure()
        num_files = (total_rows + file_rows - 1) // file_rows
        if num_files > MAX_FILES:
            raise ValueError(f"Too many files ({num_files} > {MAX_FILES})")
        out_files = []
        committed_rows = 0
        try:
            with tempfile.TemporaryDirectory(prefix="atlas-20m-") as tmp, duckdb.connect() as duck:
                for idx in range(num_files):
                    start = idx * file_rows + 1
                    end = min((idx + 1) * file_rows, total_rows)
                    count = end - start + 1
                    # Deterministic realistic skewed distributions across customers, dates & volumes
                    sql = f"""
                        SELECT
                            i::BIGINT AS f_1,
                            (1 + ((i * 2654435761) % 120000))::BIGINT AS f_2,
                            strftime(DATE '2026-01-01' + ((i * 37) % 364)::INTEGER, '%Y-%m-%d') AS f_3,
                            (CASE
                                WHEN (i % 20) = 0 THEN 420 + (i % 580)
                                WHEN (i % 5) = 0 THEN 120 + (i % 280)
                                ELSE 5 + ((i * 13) % 115)
                            END)::BIGINT AS f_4
                        FROM range({start}, {end + 1}) t(i)
                    """
                    tbl = duck.execute(sql).arrow().read_all()
                    # Rebuild table with exact ATF-1 Arrow schema (non-null + PARQUET:field_id metadata)
                    arrays = [pa.array(tbl.column(i).to_pylist(), type=f.type) if tbl.column(i).type != f.type else tbl.column(i) for i, f in enumerate(schema)]
                    strict_tbl = pa.Table.from_arrays(arrays, schema=schema)
                    path = Path(tmp) / f"part-{idx}.parquet"
                    pq.write_table(strict_tbl, path, compression="zstd", write_statistics=True, row_group_size=125000)
                    size = path.stat().st_size
                    if size > MAX_OBJECT_BYTES:
                        raise RuntimeError(f"Generated Parquet exceeds {MAX_OBJECT_BYTES} bytes")
                    stats = Stats(columns)
                    for batch in strict_tbl.to_batches(max_chunksize=8192):
                        stats.update(batch)
                    fid = uuid4()
                    obj_key = f"tables/{table.id}/data/{fid}.parquet"
                    desc = DataFile(fid, table.id, obj_key, file_hash(path), size, count, table.current_schema_id, stats.values)
                    objects.put_once(obj_key, path)
                    stager._register(tx, desc, len(out_files))
                    out_files.append(desc)
                    committed_rows += count
                    path.unlink()
                    if (idx + 1) % 10 == 0 or (idx + 1) == num_files:
                        print(f"  [Ingestions] staged {committed_rows:,}/{total_rows:,} rows ({idx + 1}/{num_files} files)", flush=True)
            with cat.conn.transaction(), cat._cur() as cur:
                cat._table(cur, table.id, True)
                cur.execute(
                    "UPDATE atlas.transactions SET state='STAGED' WHERE id=%s AND state='OPEN' AND expires_at>clock_timestamp() AND base_revision=(SELECT revision FROM atlas.tables WHERE id=%s) RETURNING id",
                    (tx.id, table.id),
                )
                if cur.fetchone() is None:
                    raise RuntimeError("Transaction expired or changed during 20M staging")
                cur.execute(
                    "UPDATE atlas.storage_batches SET state='READY',finished_at=clock_timestamp(),row_count=%s,file_count=%s WHERE transaction_id=%s AND state='WRITING'",
                    (committed_rows, len(out_files), tx.id),
                )
                cat._audit(cur, table.id, "storage.stage", {"transaction_id": str(tx.id), "rows": committed_rows, "files": len(out_files)})
        except BaseException:
            with cat.conn.transaction():
                cat.conn.execute(
                    "UPDATE atlas.storage_batches SET state='FAILED',finished_at=clock_timestamp(),row_count=%s,file_count=%s WHERE transaction_id=%s AND state='WRITING'",
                    (committed_rows, len(out_files), tx.id),
                )
            raise
    engine = Transactions(cat, objects)
    engine.snapshots.prepare(tx.id)
    engine.commit(tx.id)
    return cat.get_snapshot(table.id)


def customers(count=120000):
    rng = random.Random(1001)
    regions = ["North", "South", "East", "West", "Central"]
    segments = ["Retail", "Student", "Premium", "Corporate"]
    for i in range(1, count + 1):
        yield {
            "customer_id": i,
            "name": f"Customer {i}",
            "email": f"customer{i}@example.com",
            "region": regions[rng.randrange(len(regions))],
            "age": rng.randint(18, 75),
            "segment": segments[rng.randrange(len(segments))],
            "total_spend": round(rng.uniform(25, 25000), 2),
        }


def orders(count=150000, start_id=1, seed=2002):
    rng = random.Random(seed)
    statuses = ["completed", "completed", "completed", "shipped", "shipped", "processing", "cancelled", "returned"]
    channels = ["web", "web", "mobile", "mobile", "store", "partner"]
    regions = ["North", "North", "South", "East", "West", "Central"]
    for i in range(start_id, start_id + count):
        yield {
            "order_id": i,
            "customer_id": rng.randint(1, 120000),
            "order_date": f"2026-{rng.randint(1,12):02d}-{rng.randint(1,28):02d}",
            "amount": round(rng.uniform(8, 1800), 2),
            "status": statuses[rng.randrange(len(statuses))],
            "channel": channels[rng.randrange(len(channels))],
            "region": regions[rng.randrange(len(regions))],
        }


def events(count=100000):
    rng = random.Random(3003)
    event_types = ["page_view", "page_view", "page_view", "add_to_cart", "checkout", "purchase", "support_opened"]
    devices = ["desktop", "desktop", "mobile", "mobile", "mobile", "tablet"]
    countries = ["Pakistan", "United Kingdom", "United States", "Canada", "UAE"]
    for i in range(1, count + 1):
        yield {
            "event_id": i,
            "customer_id": rng.randint(1, 120000),
            "event_type": event_types[rng.randrange(len(event_types))],
            "device": devices[rng.randrange(len(devices))],
            "country": countries[rng.randrange(len(countries))],
            "event_value": round(rng.uniform(0, 500), 2),
        }


def scales(count=100000):
    rng = random.Random(5005)
    for i in range(1, count + 1):
        h = rng.randint(152, 198)
        w = round(rng.uniform(46, 125), 2)
        bmi = round(w / ((h / 100.0) ** 2), 2)
        yield {
            "scale_id": i,
            "customer_id": rng.randint(1, 120000),
            "scale_date": f"2026-{rng.randint(1,12):02d}-{rng.randint(1,28):02d}",
            "weight_kg": w,
            "height_cm": h,
            "bmi": bmi,
        }


def anomalies(count=2500):
    rng = random.Random(6006)
    base = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    for i in range(1, count + 1):
        dt = base + timedelta(minutes=rng.randint(0, 29 * 1440))
        yield {
            "anomaly_id": i,
            "customer_id": rng.randint(1, 120000),
            "anomaly_type": rng.choice(["row_count_drift", "null_spike", "schema_mismatch", "duplicate_rows", "latency_outlier"]),
            "table_name": rng.choice(["Customer Profiles", "Online Orders", "Customer Events", "Ingestions", "Customer Scales"]),
            "severity": rng.choices(["low", "medium", "high"], weights=[50, 35, 15])[0],
            "detected_at": dt,
        }


def ensure_lineage(gov, cat, src_t, dst_t, mapping):
    existing = gov.list_lineage()
    for e in existing:
        if str(e["source_table_id"]) == str(src_t.id) and str(e["target_table_id"]) == str(dst_t.id):
            return
    src_s = cat.get_snapshot(src_t.id)
    dst_s = cat.get_snapshot(dst_t.id)
    gov.add_lineage(src_t.id, src_s.id, dst_t.id, dst_s.id, mapping, "admin")


def ensure_rule(gov, table_id, name, kind, field_id=None, threshold=0):
    existing = {r["name"] for r in gov.quality_rules(table_id) if r["enabled"]}
    if name in existing:
        return
    gov.create_quality_rule(table_id, name, kind, field_id, threshold)


def main():
    objects = Objects(bucket="atlas-warehouse")
    objects.ensure()

    with connect() as conn:
        cat = Catalog(conn, "local-demo-workspace")

        customer_ds = find_or_create_dataset(cat, "Customer 360")
        retail_ds = find_or_create_dataset(cat, "Retail Analytics")
        operations_ds = find_or_create_dataset(cat, "Digital Operations")
        ingestion_ds = find_or_create_dataset(cat, "Ingestions")
        scale_ds = find_or_create_dataset(cat, "Customer Scales")
        anomaly_ds = find_or_create_dataset(cat, "Anomalies")
        telemetry_ds = find_or_create_dataset(cat, "Platform Telemetry")

        customer_table = find_or_create_table(cat, customer_ds, "Customer Profiles", [
            FieldSpec("customer_id", LogicalType.INT64, False),
            FieldSpec("name", LogicalType.UTF8, False),
            FieldSpec("email", LogicalType.UTF8, False),
            FieldSpec("region", LogicalType.UTF8, False),
            FieldSpec("age", LogicalType.INT64, False),
            FieldSpec("segment", LogicalType.UTF8, False),
            FieldSpec("total_spend", LogicalType.DOUBLE, False),
        ])
        order_table = find_or_create_table(cat, retail_ds, "Online Orders", [
            FieldSpec("order_id", LogicalType.INT64, False),
            FieldSpec("customer_id", LogicalType.INT64, False),
            FieldSpec("order_date", LogicalType.UTF8, False),
            FieldSpec("amount", LogicalType.DOUBLE, False),
            FieldSpec("status", LogicalType.UTF8, False),
            FieldSpec("channel", LogicalType.UTF8, False),
            FieldSpec("region", LogicalType.UTF8, False),
        ])
        event_table = find_or_create_table(cat, operations_ds, "Customer Events", [
            FieldSpec("event_id", LogicalType.INT64, False),
            FieldSpec("customer_id", LogicalType.INT64, False),
            FieldSpec("event_type", LogicalType.UTF8, False),
            FieldSpec("device", LogicalType.UTF8, False),
            FieldSpec("country", LogicalType.UTF8, False),
            FieldSpec("event_value", LogicalType.DOUBLE, False),
        ])
        ingestion_table = find_or_create_table(cat, ingestion_ds, "Ingestions", [
            FieldSpec("ingestion_id", LogicalType.INT64, False),
            FieldSpec("customer_id", LogicalType.INT64, False),
            FieldSpec("ingestion_date", LogicalType.UTF8, False),
            FieldSpec("data_volume_mb", LogicalType.INT64, False),
        ])
        scale_table = find_or_create_table(cat, scale_ds, "Customer Scales", [
            FieldSpec("scale_id", LogicalType.INT64, False),
            FieldSpec("customer_id", LogicalType.INT64, False),
            FieldSpec("scale_date", LogicalType.UTF8, False),
            FieldSpec("weight_kg", LogicalType.DOUBLE, False),
            FieldSpec("height_cm", LogicalType.INT64, False),
            FieldSpec("bmi", LogicalType.DOUBLE, False),
        ])
        anomaly_table = find_or_create_table(cat, anomaly_ds, "Anomalies", [
            FieldSpec("anomaly_id", LogicalType.INT64, False),
            FieldSpec("customer_id", LogicalType.INT64, False),
            FieldSpec("anomaly_type", LogicalType.UTF8, False),
            FieldSpec("table_name", LogicalType.UTF8, False),
            FieldSpec("severity", LogicalType.UTF8, False),
            FieldSpec("detected_at", LogicalType.TIMESTAMP_UTC, False),
        ])
        telemetry_table = find_or_create_table(cat, telemetry_ds, "Small File Telemetry", [
            FieldSpec("event_id", LogicalType.INT64, False),
            FieldSpec("service", LogicalType.UTF8, False),
            FieldSpec("region", LogicalType.UTF8, False),
            FieldSpec("latency_ms", LogicalType.DOUBLE, False),
            FieldSpec("status_code", LogicalType.INT64, False),
        ])

        if cat.get_snapshot(customer_table.id).row_count == 0:
            print("Seeding Customer Profiles (120,000 rows)...", flush=True)
            stage_and_commit_rows(cat, objects, customer_table, customers(120000), "demo-customers-120k-v1")

        if cat.get_snapshot(order_table.id).row_count == 0:
            print("Seeding Online Orders V1 (150,000 rows)...", flush=True)
            stage_and_commit_rows(cat, objects, order_table, orders(150000), "demo-orders-150k-v1")

        if cat.get_snapshot(order_table.id).revision == 1:
            print("Appending Online Orders V2 (+35,000 rows for time travel)...", flush=True)
            stage_and_commit_rows(cat, objects, order_table, orders(35000, start_id=150001, seed=2099), "demo-orders-35k-v2")

        if cat.get_snapshot(event_table.id).row_count == 0:
            print("Seeding Customer Events (100,000 rows)...", flush=True)
            stage_and_commit_rows(cat, objects, event_table, events(100000), "demo-events-100k-v1")

        if cat.get_snapshot(scale_table.id).row_count == 0:
            print("Seeding Customer Scales (100,000 rows)...", flush=True)
            stage_and_commit_rows(cat, objects, scale_table, scales(100000), "demo-scales-100k-v1")

        if cat.get_snapshot(anomaly_table.id).row_count == 0:
            print("Seeding Anomalies (2,500 rows)...", flush=True)
            stage_and_commit_rows(cat, objects, anomaly_table, anomalies(2500), "demo-anomalies-2500-v1")

        if cat.get_snapshot(telemetry_table.id).row_count == 0:
            print("Seeding Small File Telemetry (24,000 rows in 12 small files for compaction)...", flush=True)
            rng = random.Random(7007)
            svcs = ["ingest-api", "query-engine", "catalog-pg", "object-store", "lineage-worker"]
            regs = ["us-east", "eu-west", "ap-south"]
            rows_tel = (
                {
                    "event_id": i,
                    "service": svcs[rng.randrange(len(svcs))],
                    "region": regs[rng.randrange(len(regs))],
                    "latency_ms": round(rng.uniform(4.5, 420.0), 2),
                    "status_code": rng.choices([200, 201, 409, 429, 500], weights=[82, 10, 4, 2, 2])[0],
                }
                for i in range(1, 24001)
            )
            stage_and_commit_rows(cat, objects, telemetry_table, rows_tel, "demo-telemetry-smallfiles-v1", file_rows=2000)

        if cat.get_snapshot(ingestion_table.id).row_count < SCALE_ROWS:
            print(f"Seeding Ingestions ({SCALE_ROWS:,} real ATF-1 Parquet rows)...", flush=True)
            stage_and_commit_ingestions_fast(cat, objects, ingestion_table, SCALE_ROWS, f"demo-ingestions-{SCALE_ROWS}-v1")

        gov = Governance(cat)

        # Lineage DAG: Customer Profiles -> Online Orders -> Customer Events -> Ingestions
        #              Customer Profiles -> Customer Scales -> Anomalies
        ensure_lineage(gov, cat, customer_table, order_table, [{"source_field_id": 1, "target_field_id": 2}])
        ensure_lineage(gov, cat, order_table, event_table, [{"source_field_id": 2, "target_field_id": 2}])
        ensure_lineage(gov, cat, event_table, ingestion_table, [{"source_field_id": 2, "target_field_id": 2}])
        ensure_lineage(gov, cat, customer_table, scale_table, [{"source_field_id": 1, "target_field_id": 2}])
        ensure_lineage(gov, cat, scale_table, anomaly_table, [{"source_field_id": 2, "target_field_id": 2}])

        # Quality rules
        c_cols = {c.name: c for c in cat.columns(customer_table.id)}
        o_cols = {c.name: c for c in cat.columns(order_table.id)}
        e_cols = {c.name: c for c in cat.columns(event_table.id)}
        s_cols = {c.name: c for c in cat.columns(scale_table.id)}
        a_cols = {c.name: c for c in cat.columns(anomaly_table.id)}
        t_cols = {c.name: c for c in cat.columns(telemetry_table.id)}

        ensure_rule(gov, customer_table.id, "customer_id not null", "not_null", c_cols["customer_id"].field_id)
        ensure_rule(gov, customer_table.id, "customer_id unique", "unique", c_cols["customer_id"].field_id)
        ensure_rule(gov, order_table.id, "order_id not null", "not_null", o_cols["order_id"].field_id)
        ensure_rule(gov, order_table.id, "order amount <= 5000", "max_value", o_cols["amount"].field_id, 5000)
        ensure_rule(gov, order_table.id, "order drift <= 15%", "row_count_change_pct", None, 15)
        ensure_rule(gov, event_table.id, "event_id not null", "not_null", e_cols["event_id"].field_id)
        ensure_rule(gov, scale_table.id, "scale_id not null", "not_null", s_cols["scale_id"].field_id)
        ensure_rule(gov, scale_table.id, "bmi realistic max", "max_value", s_cols["bmi"].field_id, 60)
        ensure_rule(gov, anomaly_table.id, "anomaly_id unique", "unique", a_cols["anomaly_id"].field_id)
        ensure_rule(gov, telemetry_table.id, "latency SLA <= 500ms", "max_value", t_cols["latency_ms"].field_id, 500)

        # Policies (deny, redact, null)
        gov.create_policy(customer_table.id, c_cols["email"].field_id, "analyst", "redact")
        gov.create_policy(customer_table.id, c_cols["email"].field_id, "restricted", "deny")
        gov.create_policy(customer_table.id, c_cols["total_spend"].field_id, "viewer", "null")
        gov.create_policy(order_table.id, o_cols["customer_id"].field_id, "analyst", "redact")

        # Run quality checks if none recorded recently for those tables
        for tbl in (customer_table, order_table, event_table, scale_table, anomaly_table, telemetry_table):
            if not gov.quality_runs(tbl.id):
                gov.run_quality(tbl.id)

        # Seed realistic multi-team query usage over the last 14 days (idempotent check)
        existing_teams = conn.execute(
            "SELECT count(DISTINCT team) FROM atlas.query_usage WHERE owner_subject=%s",
            ("local-demo-workspace",),
        ).fetchone()[0]
        if existing_teams < 4:
            rng = random.Random(9009)
            now = datetime.now(timezone.utc)
            teams = [
                ("analytics-team", "analyst", [order_table, event_table, ingestion_table], 2.4),
                ("retail-team", "retail-ops", [order_table, customer_table], 1.5),
                ("operations-team", "ops-lead", [telemetry_table, anomaly_table, event_table], 1.1),
                ("ml-science", "ml-runner", [customer_table, scale_table, ingestion_table], 3.2),
                ("platform-eng", "sre", [telemetry_table, ingestion_table], 0.9),
            ]
            with conn.transaction(), cat._cur() as cur:
                for day_off in range(13, -1, -1):
                    for team, principal, tbls, weight in teams:
                        n_queries = rng.randint(2, 6)
                        for _ in range(n_queries):
                            tbl = rng.choice(tbls)
                            snap = cat.get_snapshot(tbl.id)
                            vbytes = int(max(65536, min(snap.row_count * 14, 180 * 1024 * 1024)) * rng.uniform(0.6, 1.0))
                            vfiles = max(1, min(80, snap.row_count // 250000 or 1))
                            elapsed = round(rng.uniform(28.0, 420.0) * (1.0 + vfiles * 0.04), 2)
                            cost = round((vbytes / (1024 ** 3)) * 0.02 + (elapsed / 1000.0) * 0.0001 * weight, 9)
                            ts = now - timedelta(days=day_off, hours=rng.randint(1, 22), minutes=rng.randint(0, 59))
                            cur.execute(
                                """INSERT INTO atlas.query_usage
                                (id,owner_subject,team,principal,table_id,snapshot_id,verified_bytes,verified_files,elapsed_ms,result_rows,estimated_cost,occurred_at)
                                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                                (uuid4(), "local-demo-workspace", team, principal, tbl.id, snap.id, vbytes, vfiles, elapsed, rng.randint(5, 250), cost, ts),
                            )

        # Print real verified totals
        summary = gov.catalog_summary()
        total_rows = sum(r["row_count"] for r in summary)
        total_bytes = sum(r["parquet_bytes"] for r in summary)
        print(f"Seed complete! {len(summary)} tables, {total_rows:,} real committed ATF-1 rows, {total_bytes / (1024*1024):.2f} MiB ZSTD Parquet.", flush=True)
        for r in summary:
            print(f"  - {r['dataset_name']} / {r['table_name']}: {r['row_count']:,} rows · V{r['revision']} · {r['file_count']} files · {r['parquet_bytes']/(1024*1024):.2f} MiB", flush=True)


if __name__ == "__main__":
    main()
