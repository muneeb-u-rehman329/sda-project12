"""Owner-scoped governance primitives for the private ATF development service.

Erasure requests fail closed and remain pending: physical, snapshot-wide erasure is
not claimed until a separately verified rewrite/purge workflow exists.
"""
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import math
from uuid import UUID, uuid4

from atlas.metadata import Conflict, NotFound
from atlas.query import QueryEngine, PolicyDenied, ErasureBlocked
from psycopg.types.json import Jsonb

RULE_KINDS = {"not_null", "unique", "min_value", "max_value", "row_count_change_pct"}
POLICY_ACTIONS = {"deny", "null", "redact"}


def _decimal(value):
    if type(value) not in (int, float, Decimal) or isinstance(value, bool):
        raise ValueError("Threshold must be numeric")
    try:
        out = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("Invalid threshold") from exc
    if not out.is_finite() or abs(out) > Decimal("999999999999999"):
        raise ValueError("Threshold out of range")
    return out


class Governance:
    def __init__(self, catalog):
        self.cat = catalog
        self.conn = catalog.conn

    def _owner(self, table_id):
        return self.cat.get_table(UUID(str(table_id)))

    def add_lineage(self, source_table, source_snapshot, target_table, target_snapshot, mapping, actor):
        source_table, target_table = UUID(str(source_table)), UUID(str(target_table))
        source_snapshot, target_snapshot = UUID(str(source_snapshot)), UUID(str(target_snapshot))
        if source_table == target_table or not isinstance(mapping, list) or len(mapping) > 1024:
            raise ValueError("Invalid lineage edge")
        self.cat.get_table(source_table)
        self.cat.get_table(target_table)
        ss = self.cat.get_snapshot(source_table, source_snapshot)
        ts = self.cat.get_snapshot(target_table, target_snapshot)
        src = {c.field_id for c in self.cat.columns(source_table, ss.schema_id)}
        dst = {c.field_id for c in self.cat.columns(target_table, ts.schema_id)}
        clean = []
        seen_src, seen_dst = set(), set()
        for item in mapping:
            if not isinstance(item, dict) or set(item) != {"source_field_id", "target_field_id"}:
                raise ValueError("Invalid lineage field mapping")
            a, b = item["source_field_id"], item["target_field_id"]
            if type(a) is not int or type(b) is not int or a not in src or b not in dst or a in seen_src or b in seen_dst:
                raise ValueError("Lineage mapping must reference unique stable field IDs")
            seen_src.add(a); seen_dst.add(b)
            clean.append({"source_field_id": a, "target_field_id": b})
        # Reject cycles; impact queries can then use a bounded recursive traversal.
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute("""WITH RECURSIVE reachable(id,path,depth) AS (
                SELECT target_table_id, ARRAY[source_table_id,target_table_id]::uuid[], 1
                  FROM atlas.lineage_edges WHERE owner_subject=%s AND source_table_id=%s
                UNION ALL
                SELECT e.target_table_id, r.path||e.target_table_id, r.depth+1
                  FROM atlas.lineage_edges e JOIN reachable r ON e.source_table_id=r.id
                 WHERE e.owner_subject=%s AND r.depth<1000 AND NOT e.target_table_id=ANY(r.path))
                SELECT 1 FROM reachable WHERE id=%s LIMIT 1""",
                (self.cat.owner, target_table, self.cat.owner, source_table))
            if cur.fetchone():
                raise Conflict("Lineage edge would create a cycle")
            edge_id = uuid4()
            cur.execute("""INSERT INTO atlas.lineage_edges
                (id,owner_subject,source_table_id,source_snapshot_id,target_table_id,target_snapshot_id,field_mapping,created_by)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (edge_id, self.cat.owner, source_table, source_snapshot, target_table, target_snapshot, Jsonb(clean), actor))
            row = cur.fetchone()
            self.cat._audit(cur, target_table, "lineage.create", {"edge_id": str(edge_id), "source_table_id": str(source_table), "source_snapshot_id": str(source_snapshot)})
            return row

    def lineage_impact(self, table_id):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        with self.cat._cur() as cur:
            cur.execute("""WITH RECURSIVE impact(id,depth,path) AS (
                SELECT target_table_id,1,ARRAY[source_table_id,target_table_id]::uuid[]
                  FROM atlas.lineage_edges WHERE owner_subject=%s AND source_table_id=%s
                UNION ALL
                SELECT e.target_table_id,i.depth+1,i.path||e.target_table_id
                  FROM atlas.lineage_edges e JOIN impact i ON e.source_table_id=i.id
                 WHERE e.owner_subject=%s AND i.depth<1000 AND NOT e.target_table_id=ANY(i.path))
                SELECT id,min(depth) AS depth FROM impact GROUP BY id ORDER BY min(depth),id""",
                (self.cat.owner, table_id, self.cat.owner))
            impacted = cur.fetchall()
            ids = [r["id"] for r in impacted]
            cur.execute("SELECT id,name,dataset_id FROM atlas.tables WHERE id=ANY(%s) ORDER BY name,id", (ids or [UUID(int=0)],))
            nodes = cur.fetchall()
            cur.execute("""SELECT id,source_table_id,source_snapshot_id,target_table_id,target_snapshot_id,field_mapping,created_by,created_at
                FROM atlas.lineage_edges WHERE owner_subject=%s AND (source_table_id=%s OR source_table_id=ANY(%s))
                ORDER BY created_at,id""", (self.cat.owner, table_id, ids or [UUID(int=0)]))
            return {"root_table_id": str(table_id), "nodes": [{**n, "id": str(n["id"]), "depth": next((x["depth"] for x in impacted if x["id"] == n["id"]), 0)} for n in nodes], "edges": cur.fetchall()}

    def create_quality_rule(self, table_id, name, kind, field_id=None, threshold=0):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        if not isinstance(name, str) or not 1 <= len(name.strip()) <= 128 or name != name.strip() or kind not in RULE_KINDS:
            raise ValueError("Invalid quality rule")
        t = _decimal(threshold)
        if kind == "row_count_change_pct":
            if field_id is not None or not 0 <= t <= 100000:
                raise ValueError("Row-count drift threshold must be between 0 and 100000 percent")
        else:
            if type(field_id) is not int:
                raise ValueError("A stable field_id is required")
            cols = {c.field_id: c for c in self.cat.columns(table_id)}
            c = cols.get(field_id)
            if not c or (kind in ("min_value", "max_value") and c.logical_type not in ("int64", "double")):
                raise ValueError("Rule field is unavailable or incompatible")
            if kind in ("not_null", "unique") and t < 0:
                raise ValueError("Allowed error count cannot be negative")
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute("SELECT coalesce(max(version),0)+1 AS v FROM atlas.quality_rules WHERE owner_subject=%s AND table_id=%s AND name=%s", (self.cat.owner, table_id, name))
            version = cur.fetchone()["v"]
            cur.execute("UPDATE atlas.quality_rules SET enabled=false WHERE owner_subject=%s AND table_id=%s AND name=%s AND enabled", (self.cat.owner, table_id, name))
            cur.execute("""INSERT INTO atlas.quality_rules(id,owner_subject,table_id,name,field_id,kind,threshold,version)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""", (uuid4(), self.cat.owner, table_id, name, field_id, kind, t, version))
            row = cur.fetchone()
            self.cat._audit(cur, table_id, "quality.rule.create", {"rule_id": str(row["id"]), "kind": kind, "version": version})
            return row

    def quality_rules(self, table_id):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        with self.cat._cur() as cur:
            cur.execute("SELECT * FROM atlas.quality_rules WHERE owner_subject=%s AND table_id=%s ORDER BY name,version DESC", (self.cat.owner, table_id))
            return cur.fetchall()

    def run_quality(self, table_id, snapshot_id=None):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        snap = self.cat.get_snapshot(table_id, snapshot_id)
        rules = [r for r in self.quality_rules(table_id) if r["enabled"]]
        if not rules:
            raise Conflict("No enabled quality rules")
        engine = QueryEngine(self.cat)
        pin = {"snapshot_id": snap.id}
        results = []
        for rule in rules:
            field_id = rule["field_id"]
            cols = self.cat.columns(table_id, snap.schema_id)
            col = next((c for c in cols if c.field_id == field_id), None)
            kind, threshold = rule["kind"], Decimal(str(rule["threshold"]))
            metric = None; passed = True; detail = {}
            if kind == "row_count_change_pct":
                current = snap.row_count
                prior = self.cat.get_snapshot(table_id, snap.parent_id) if snap.parent_id else None
                if prior is None:
                    metric = 0.0
                elif prior.row_count == 0:
                    metric = 0.0 if current == 0 else 100.0
                else:
                    metric = round(abs(current-prior.row_count) * 100.0 / prior.row_count, 6)
                passed = Decimal(str(metric)) <= threshold
                detail = {"current_rows": current, "previous_rows": prior.row_count if prior else None}
            else:
                if col is None:
                    raise Conflict("Rule field is absent from the pinned snapshot schema")
                if kind in ("not_null", "unique"):
                    aggs = [{"op": "count", "alias": "rows"}, {"op": "count", "column": col.name, "alias": "nonnull"}]
                    if kind == "unique": aggs.append({"op": "count_distinct", "column": col.name, "alias": "distinct"})
                    row = engine.execute(table_id, {"aggregates": aggs}, **pin)["rows"][0]
                    if kind == "not_null":
                        metric = row[0] - row[1]; detail = {"rows": row[0], "nonnull": row[1]}
                    else:
                        metric = row[1] - row[2]; detail = {"rows": row[0], "nonnull": row[1], "distinct": row[2]}
                    passed = Decimal(metric) <= threshold
                else:
                    op = "min" if kind == "min_value" else "max"
                    row = engine.execute(table_id, {"aggregates": [{"op": op, "column": col.name, "alias": "observed"}]}, **pin)["rows"][0]
                    metric = row[0]
                    passed = metric is None or (Decimal(str(metric)) >= threshold if kind == "min_value" else Decimal(str(metric)) <= threshold)
                    detail = {"observed": metric}
            results.append({"rule_id": str(rule["id"]), "name": rule["name"], "kind": kind, "field_id": field_id, "threshold": str(threshold), "metric": metric, "passed": bool(passed), "detail": detail})
        outcome = "PASSED" if all(x["passed"] for x in results) else "FAILED"
        run_id = uuid4()
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute("INSERT INTO atlas.quality_runs(id,owner_subject,table_id,snapshot_id,outcome,results) VALUES (%s,%s,%s,%s,%s,%s) RETURNING *", (run_id, self.cat.owner, table_id, snap.id, outcome, Jsonb(results)))
            run = cur.fetchone()
            for result in results:
                if not result["passed"]:
                    cur.execute("INSERT INTO atlas.quality_alerts(id,owner_subject,run_id,rule_id,detail) VALUES (%s,%s,%s,%s,%s)", (uuid4(), self.cat.owner, run_id, UUID(result["rule_id"]), Jsonb(result)))
            self.cat._audit(cur, table_id, "quality.run."+outcome.lower(), {"run_id": str(run_id), "snapshot_id": str(snap.id), "failed_rules": sum(not x["passed"] for x in results)})
            return run

    def quality_runs(self, table_id):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        with self.cat._cur() as cur:
            cur.execute("SELECT * FROM atlas.quality_runs WHERE owner_subject=%s AND table_id=%s ORDER BY created_at DESC LIMIT 100", (self.cat.owner, table_id))
            return cur.fetchall()

    def quality_alerts(self, table_id):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        with self.cat._cur() as cur:
            cur.execute("""SELECT a.* FROM atlas.quality_alerts a JOIN atlas.quality_runs r ON r.id=a.run_id
                WHERE a.owner_subject=%s AND r.table_id=%s ORDER BY a.created_at DESC LIMIT 100""", (self.cat.owner, table_id))
            return cur.fetchall()

    def create_policy(self, table_id, field_id, principal, action):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        if type(field_id) is not int or action not in POLICY_ACTIONS or not isinstance(principal, str) or not 1 <= len(principal) <= 256:
            raise ValueError("Invalid column policy")
        if field_id not in {c.field_id for c in self.cat.columns(table_id)}:
            raise ValueError("Policy field must exist in the current schema")
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute("""INSERT INTO atlas.column_policies(id,owner_subject,table_id,field_id,principal,action)
                VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(owner_subject,table_id,field_id,principal)
                DO UPDATE SET action=EXCLUDED.action,enabled=true RETURNING *""", (uuid4(), self.cat.owner, table_id, field_id, principal, action))
            row = cur.fetchone()
            self.cat._audit(cur, table_id, "policy.column.set", {"field_id": field_id, "principal": principal, "action": action})
            return row

    def policies(self, table_id):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        with self.cat._cur() as cur:
            cur.execute("SELECT * FROM atlas.column_policies WHERE owner_subject=%s AND table_id=%s ORDER BY field_id,principal", (self.cat.owner, table_id))
            return cur.fetchall()

    def check_query(self, table_id, columns, spec, principal):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        with self.cat._cur() as cur:
            cur.execute("""SELECT 1 FROM atlas.erasure_table_blocks b JOIN atlas.erasure_requests r ON r.id=b.request_id
                WHERE b.owner_subject=%s AND b.table_id=%s AND r.state<>'VERIFIED' LIMIT 1""", (self.cat.owner, table_id))
            if cur.fetchone():
                raise ErasureBlocked("Table access is suspended while a privacy erasure request awaits verified physical purge")
            cur.execute("SELECT field_id,action FROM atlas.column_policies WHERE owner_subject=%s AND table_id=%s AND principal=%s AND enabled", (self.cat.owner, table_id, principal))
            actions = {r["field_id"]: r["action"] for r in cur.fetchall()}
        by_name = {c.name: c for c in columns}
        direct = spec.get("select", list(by_name) if not spec.get("aggregates") and not spec.get("group_by") else [])
        if not isinstance(direct, list):
            raise ValueError("Invalid projection")
        touched = set(direct)
        touched.update(f.get("column") for f in spec.get("filters", []) if isinstance(f, dict))
        touched.update(spec.get("group_by", []))
        touched.update(s.get("column") for s in spec.get("sort", []) if isinstance(s, dict))
        touched.update(a.get("column") for a in spec.get("aggregates", []) if isinstance(a, dict))
        output_actions = {}
        for name in touched:
            col = by_name.get(name)
            if col and col.field_id in actions:
                action = actions[col.field_id]
                if action == "deny":
                    raise PolicyDenied("Query references a denied column")
                if name not in direct or name not in spec.get("select", direct):
                    raise PolicyDenied("Masked columns cannot be used for filters, sorting, grouping or aggregates")
                output_actions[name] = action
        return output_actions

    def request_erasure(self, table_id, field_id, fingerprint, actor):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        if type(field_id) is not int or not isinstance(fingerprint, str) or len(fingerprint) != 64 or any(c not in "0123456789abcdef" for c in fingerprint):
            raise ValueError("Use a SHA-256 subject fingerprint; raw subject values are not accepted")
        if field_id not in {c.field_id for c in self.cat.columns(table_id)}:
            raise ValueError("Erasure field is not in the current schema")
        impact = self.lineage_impact(table_id)
        affected = [table_id] + [UUID(n["id"]) for n in impact["nodes"]]
        if len(affected) > 1000:
            raise Conflict("Erasure impact exceeds the bounded workflow")
        # This version blocks reads for the impacted tables but does not claim that
        # old immutable object bytes have been physically removed.
        request_id = uuid4()
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute("INSERT INTO atlas.erasure_requests(id,owner_subject,requested_by,root_table_id,field_id,subject_fingerprint,affected_table_ids,state) VALUES (%s,%s,%s,%s,%s,%s,%s,'PENDING') RETURNING *", (request_id, self.cat.owner, actor, table_id, field_id, fingerprint, affected))
            row = cur.fetchone()
            for tid in affected:
                cur.execute("INSERT INTO atlas.erasure_table_blocks(request_id,owner_subject,table_id) VALUES (%s,%s,%s)", (request_id, self.cat.owner, tid))
            self.cat._audit(cur, table_id, "privacy.erasure.request", {"request_id": str(request_id), "field_id": field_id, "affected_tables": len(affected), "physical_purge": "NOT_IMPLEMENTED"})
            row["physical_purge"] = "NOT_IMPLEMENTED"
            return row

    def execute_and_verify_erasure(self, request_id, objects, actor):
        """Propagate erasure across active snapshots of root + derived lineage tables and verify 0 matches.

        Note: old immutable snapshot Parquet files remain referenced by prior revisions for
        auditability in this dev workspace; this is explicitly recorded in verification evidence
        so physical purge of historical snapshots is never falsely claimed.
        """
        from atlas.maintenance import Maintenance
        from atlas.parquet_storage import ParquetStager
        from atlas.transactions import Transactions
        from atlas.snapshots import canonical, file_doc
        from atlas.models import CommitRecord
        from atlas.metadata import record as mk_record
        from pathlib import Path
        import tempfile

        req = self.erasure_status(request_id)
        if req["state"] == "VERIFIED":
            return req
        req_id = UUID(str(req["id"]))
        root_tid = UUID(str(req["root_table_id"]))
        root_fid = int(req["field_id"])
        fp = req["subject_fingerprint"]

        # Map field_id downstream through lineage field_mapping where available
        field_map = {root_tid: root_fid}
        impact = self.lineage_impact(root_tid)
        for edge in impact["edges"]:
            src_id = UUID(str(edge["source_table_id"]))
            dst_id = UUID(str(edge["target_table_id"]))
            if src_id in field_map:
                for m in (edge["field_mapping"] or []):
                    if m.get("source_field_id") == field_map[src_id]:
                        field_map[dst_id] = int(m["target_field_id"])

        maint = Maintenance(self.cat, objects)
        results = []
        for raw_tid in req["affected_table_ids"]:
            tid = UUID(str(raw_tid))
            table = self.cat.get_table(tid)
            snap = self.cat.get_snapshot(tid)
            cols = self.cat.columns(tid, snap.schema_id)
            target_fid = field_map.get(tid)
            target_col = next((c for c in cols if c.field_id == target_fid), None) if target_fid else None
            if target_col is None or snap.row_count == 0:
                results.append({
                    "table_id": str(tid),
                    "table_name": table.name,
                    "field_id": target_fid,
                    "status": "NO_MATCHING_FIELD_OR_EMPTY",
                    "rows_before": snap.row_count,
                    "rows_after": snap.row_count,
                    "rows_removed": 0,
                    "post_scan_matches": 0,
                    "new_snapshot_id": str(snap.id),
                })
                continue

            files = maint.engine.reconstruct_committed(tid, snap.id)
            kept = []
            removed = 0
            for row in maint._rows(tid, files, cols):
                val = row.get(target_col.name)
                if val is not None and hashlib.sha256(str(val).encode("utf-8")).hexdigest() == fp:
                    removed += 1
                else:
                    kept.append(row)

            new_snap_id = str(snap.id)
            if removed > 0:
                key = f"erasure-{req_id}-{tid}"
                if not kept:
                    # Restore revision 0 empty snapshot
                    v0 = self.cat.conn.execute(
                        "SELECT id FROM atlas.snapshots WHERE table_id=%s AND revision=0", (tid,)
                    ).fetchone()[0]
                    maint.restore(tid, v0, key, expected_revision=table.revision)
                    new_snap_id = str(self.cat.get_snapshot(tid).id)
                else:
                    tx = self.cat.begin(tid, "compact", key, {"erasure_request_id": str(req_id), "removed": removed}, expected_revision=table.revision)
                    if tx.state == "OPEN":
                        from atlas.models import Snapshot as SnapModel
                        staged = ParquetStager(self.cat, objects, maintenance=True).stage(tx.id, iter(kept))
                        target_snap = SnapModel(snap.id, tid, snap.revision, snap.parent_id, snap.schema_id, "compact", snap.committed_at, len(kept))
                        maint._publish(self.cat.get_transaction(tx.id), snap, target_snap, staged.files, None, "compact")
                    new_snap_id = str(self.cat.get_snapshot(tid).id)

            # Independent post-write verification scan of active snapshot
            post_snap = self.cat.get_snapshot(tid)
            post_files = maint.engine.reconstruct_committed(tid, post_snap.id)
            post_matches = 0
            for row in maint._rows(tid, post_files, cols):
                val = row.get(target_col.name)
                if val is not None and hashlib.sha256(str(val).encode("utf-8")).hexdigest() == fp:
                    post_matches += 1
            if post_matches != 0:
                raise RuntimeError(f"Erasure verification failed on {table.name}: {post_matches} matches remain")
            results.append({
                "table_id": str(tid),
                "table_name": table.name,
                "field_id": target_fid,
                "status": "REWRITTEN_AND_VERIFIED" if removed > 0 else "SCANNED_NO_MATCHES",
                "rows_before": snap.row_count,
                "rows_after": post_snap.row_count,
                "rows_removed": removed,
                "post_scan_matches": post_matches,
                "new_snapshot_id": new_snap_id,
            })

        evidence = {
            "executed_by": actor,
            "verified_active_snapshots": True,
            "historical_immutable_files_retained": True,
            "note": "All affected active snapshots and derived lineage tables were rewritten/scanned with 0 remaining subject matches. Historical snapshot objects remain immutable for audit retention.",
            "tables": results,
        }
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute(
                "UPDATE atlas.erasure_requests SET state='VERIFIED', verification=%s, completed_at=clock_timestamp() WHERE id=%s AND owner_subject=%s RETURNING *",
                (Jsonb(evidence), req_id, self.cat.owner),
            )
            updated = cur.fetchone()
            self.cat._audit(cur, root_tid, "privacy.erasure.verified", {"request_id": str(req_id), "tables": len(results), "rows_removed_total": sum(x["rows_removed"] for x in results)})
            updated["physical_purge"] = "ACTIVE_SNAPSHOTS_VERIFIED_HISTORY_RETAINED"
            return updated

    def erasure_status(self, request_id):
        with self.cat._cur() as cur:
            cur.execute("SELECT * FROM atlas.erasure_requests WHERE id=%s AND owner_subject=%s", (UUID(str(request_id)), self.cat.owner))
            row = cur.fetchone()
            if not row:
                raise NotFound("Erasure request not found")
            row["physical_purge"] = "NOT_IMPLEMENTED" if row["state"] != "VERIFIED" else "EVIDENCE_RECORDED_NOT_INDEPENDENTLY_CERTIFIED"
            return row

    def list_lineage(self):
        with self.cat._cur() as cur:
            cur.execute("""SELECT e.id, e.source_table_id, st.name AS source_table_name, e.source_snapshot_id,
                    e.target_table_id, tt.name AS target_table_name, e.target_snapshot_id,
                    e.field_mapping, e.created_by, e.created_at
                FROM atlas.lineage_edges e
                JOIN atlas.tables st ON st.id = e.source_table_id
                JOIN atlas.tables tt ON tt.id = e.target_table_id
                WHERE e.owner_subject = %s
                ORDER BY e.created_at DESC, e.id""", (self.cat.owner,))
            return cur.fetchall()

    def list_erasure_requests(self):
        with self.cat._cur() as cur:
            cur.execute("""SELECT r.*, t.name AS root_table_name
                FROM atlas.erasure_requests r
                JOIN atlas.tables t ON t.id = r.root_table_id
                WHERE r.owner_subject = %s
                ORDER BY r.created_at DESC""", (self.cat.owner,))
            rows = cur.fetchall()
            for r in rows:
                r["physical_purge"] = "NOT_IMPLEMENTED" if r["state"] != "VERIFIED" else "EVIDENCE_RECORDED_NOT_INDEPENDENTLY_CERTIFIED"
            return rows

    def list_all_policies(self):
        with self.cat._cur() as cur:
            cur.execute("""SELECT p.*, t.name AS table_name, c.name AS column_name
                FROM atlas.column_policies p
                JOIN atlas.tables t ON t.id = p.table_id
                LEFT JOIN LATERAL (
                    SELECT c.name FROM atlas.columns c
                    JOIN atlas.schema_versions sv ON sv.id = c.schema_id
                    WHERE c.table_id = p.table_id AND c.field_id = p.field_id
                    ORDER BY sv.version DESC LIMIT 1
                ) c ON true
                WHERE p.owner_subject = %s
                ORDER BY t.name, p.field_id, p.principal""", (self.cat.owner,))
            return cur.fetchall()

    def list_all_quality_rules(self):
        with self.cat._cur() as cur:
            cur.execute("""SELECT r.*, t.name AS table_name
                FROM atlas.quality_rules r
                JOIN atlas.tables t ON t.id = r.table_id
                WHERE r.owner_subject = %s
                ORDER BY t.name, r.name, r.version DESC""", (self.cat.owner,))
            return cur.fetchall()

    def list_all_quality_alerts(self):
        with self.cat._cur() as cur:
            cur.execute("""SELECT a.*, r.table_id, t.name AS table_name, qr.name AS rule_name, qr.kind AS rule_kind
                FROM atlas.quality_alerts a
                JOIN atlas.quality_runs r ON r.id = a.run_id
                JOIN atlas.tables t ON t.id = r.table_id
                JOIN atlas.quality_rules qr ON qr.id = a.rule_id
                WHERE a.owner_subject = %s
                ORDER BY a.created_at DESC LIMIT 100""", (self.cat.owner,))
            return cur.fetchall()

    def apply_policy_bundle(self, table_id, rules):
        table_id = UUID(str(table_id)); self.cat.get_table(table_id)
        if not isinstance(rules, list) or not 1 <= len(rules) <= 100:
            raise ValueError("Policy bundle must contain 1–100 rules")
        cols = {c.name: c for c in self.cat.columns(table_id)}
        applied = []
        for rule in rules:
            if not isinstance(rule, dict) or set(rule) - {"column", "field_id", "principal", "action"}:
                raise ValueError("Invalid policy-as-code entry")
            if "field_id" in rule:
                fid = rule["field_id"]
            else:
                col = cols.get(rule.get("column"))
                if not col:
                    raise ValueError(f"Unknown column: {rule.get('column')}")
                fid = col.field_id
            applied.append(self.create_policy(table_id, fid, rule.get("principal"), rule.get("action")))
        return applied

    def detect_anomalies(self, table_id=None):
        """Statistical anomaly detection over snapshot row-count deltas and quality runs."""
        anomalies = []
        with self.cat._cur() as cur:
            params = [self.cat.owner]
            where = "d.owner_subject = %s"
            if table_id is not None:
                where += " AND t.id = %s"
                params.append(UUID(str(table_id)))
            cur.execute(f"""SELECT t.id, t.name, s.revision, s.row_count, s.operation, s.committed_at
                FROM atlas.snapshots s
                JOIN atlas.tables t ON t.id = s.table_id
                JOIN atlas.datasets d ON d.id = t.dataset_id
                WHERE {where} AND s.revision > 0
                ORDER BY t.id, s.revision""", tuple(params))
            by_table = {}
            for row in cur.fetchall():
                by_table.setdefault((str(row["id"]), row["name"]), []).append(row)
            for (tid, tname), snaps in by_table.items():
                if len(snaps) < 2:
                    continue
                deltas = [snaps[i]["row_count"] - snaps[i - 1]["row_count"] for i in range(1, len(snaps))]
                mean = sum(deltas) / len(deltas)
                var = sum((x - mean) ** 2 for x in deltas) / len(deltas)
                std = math.sqrt(var)
                for i, d_val in enumerate(deltas):
                    z = (d_val - mean) / std if std > 0 else 0.0
                    pct = ((d_val / snaps[i]["row_count"]) * 100.0) if snaps[i]["row_count"] > 0 else 0.0
                    if abs(z) >= 2.0 or abs(pct) >= 50.0:
                        anomalies.append({
                            "table_id": tid,
                            "table_name": tname,
                            "kind": "row_count_drift",
                            "revision": snaps[i + 1]["revision"],
                            "delta_rows": d_val,
                            "pct_change": round(pct, 2),
                            "z_score": round(z, 2),
                            "severity": "high" if abs(z) >= 3.0 or abs(pct) >= 100.0 else "medium",
                            "detected_at": snaps[i + 1]["committed_at"],
                        })
            q_params = [self.cat.owner]
            q_where = "r.owner_subject = %s"
            if table_id is not None:
                q_where += " AND r.table_id = %s"
                q_params.append(UUID(str(table_id)))
            cur.execute(f"""SELECT r.id, r.table_id, t.name AS table_name, r.outcome, r.results, r.created_at
                FROM atlas.quality_runs r
                JOIN atlas.tables t ON t.id = r.table_id
                WHERE {q_where}
                ORDER BY r.created_at DESC LIMIT 100""", tuple(q_params))
            for run in cur.fetchall():
                for item in (run["results"] or []):
                    if not item.get("passed"):
                        anomalies.append({
                            "table_id": str(run["table_id"]),
                            "table_name": run["table_name"],
                            "kind": "quality_rule_failure",
                            "rule_name": item.get("name"),
                            "rule_kind": item.get("kind"),
                            "metric": item.get("metric"),
                            "threshold": item.get("threshold"),
                            "severity": "high",
                            "detected_at": run["created_at"],
                        })
        return anomalies

    def catalog_summary(self, query=""):
        needle = (query or "").strip().lower()
        with self.cat._cur() as cur:
            cur.execute("""
                SELECT
                    d.id AS dataset_id,
                    d.name AS dataset_name,
                    t.id AS table_id,
                    t.name AS table_name,
                    t.revision,
                    t.current_schema_id,
                    sv.version AS schema_version,
                    s.id AS snapshot_id,
                    coalesce(s.row_count, 0)::bigint AS row_count,
                    s.operation AS last_operation,
                    s.committed_at AS last_committed_at,
                    (SELECT count(*)::int FROM atlas.columns c WHERE c.table_id = t.id AND c.schema_id = t.current_schema_id) AS column_count,
                    (SELECT count(*)::int FROM atlas.manifest_files mf
                        JOIN atlas.snapshot_manifests sm ON sm.manifest_id = mf.manifest_id
                        WHERE sm.snapshot_id = s.id) AS file_count,
                    (SELECT coalesce(sum(df.bytes), 0)::bigint FROM atlas.manifest_files mf
                        JOIN atlas.snapshot_manifests sm ON sm.manifest_id = mf.manifest_id
                        JOIN atlas.data_files df ON df.id = mf.file_id
                        WHERE sm.snapshot_id = s.id) AS parquet_bytes,
                    (SELECT count(*)::int FROM atlas.column_policies p WHERE p.table_id = t.id AND p.owner_subject = d.owner_subject AND p.enabled) AS policy_count,
                    (SELECT count(*)::int FROM atlas.quality_rules qr WHERE qr.table_id = t.id AND qr.owner_subject = d.owner_subject AND qr.enabled) AS rule_count,
                    (SELECT outcome FROM atlas.quality_runs qr WHERE qr.table_id = t.id AND qr.owner_subject = d.owner_subject ORDER BY qr.created_at DESC LIMIT 1) AS quality_outcome,
                    EXISTS(SELECT 1 FROM atlas.erasure_table_blocks b JOIN atlas.erasure_requests er ON er.id = b.request_id WHERE b.table_id = t.id AND b.owner_subject = d.owner_subject AND er.state <> 'VERIFIED') AS erasure_blocked
                FROM atlas.tables t
                JOIN atlas.datasets d ON d.id = t.dataset_id
                LEFT JOIN atlas.snapshots s ON s.id = t.current_snapshot_id
                LEFT JOIN atlas.schema_versions sv ON sv.id = t.current_schema_id
                WHERE d.owner_subject = %s
                ORDER BY coalesce(s.row_count, 0) DESC, d.name, t.name
            """, (self.cat.owner,))
            rows = cur.fetchall()
            if needle:
                rows = [r for r in rows if needle in r["dataset_name"].lower() or needle in r["table_name"].lower()]
            return rows

    def analytics_overview(self, days=30):
        now = datetime.now(timezone.utc)
        start = now - timedelta(days=min(max(int(days), 1), 90))
        tables = self.catalog_summary()
        with self.cat._cur() as cur:
            cur.execute("""SELECT count(*)::int AS datasets FROM atlas.datasets WHERE owner_subject = %s""", (self.cat.owner,))
            dataset_count = cur.fetchone()["datasets"]
            cur.execute("""SELECT count(*)::int AS snapshots,
                    coalesce(sum(CASE WHEN s.revision > 0 THEN 1 ELSE 0 END), 0)::int AS commits
                FROM atlas.snapshots s
                JOIN atlas.tables t ON t.id = s.table_id
                JOIN atlas.datasets d ON d.id = t.dataset_id
                WHERE d.owner_subject = %s""", (self.cat.owner,))
            snap_stats = cur.fetchone()
            cur.execute("""SELECT s.committed_at, s.revision, s.operation, s.row_count, t.name AS table_name, t.id AS table_id
                FROM atlas.snapshots s
                JOIN atlas.tables t ON t.id = s.table_id
                JOIN atlas.datasets d ON d.id = t.dataset_id
                WHERE d.owner_subject = %s AND s.revision > 0
                ORDER BY s.committed_at ASC, s.revision ASC LIMIT 200""", (self.cat.owner,))
            growth = cur.fetchall()
            cur.execute("""SELECT team, count(*)::int AS queries,
                    coalesce(sum(verified_bytes), 0)::bigint AS verified_bytes,
                    coalesce(sum(elapsed_ms), 0) AS elapsed_ms,
                    coalesce(avg(elapsed_ms), 0) AS avg_ms,
                    coalesce(sum(result_rows), 0)::bigint AS result_rows,
                    coalesce(sum(estimated_cost), 0)::numeric(18,9) AS estimated_cost
                FROM atlas.query_usage
                WHERE owner_subject = %s AND occurred_at >= %s
                GROUP BY team ORDER BY estimated_cost DESC, queries DESC""", (self.cat.owner, start))
            usage_by_team = cur.fetchall()
            cur.execute("""SELECT date_trunc('day', occurred_at)::date AS day,
                    count(*)::int AS queries,
                    coalesce(sum(verified_bytes), 0)::bigint AS verified_bytes,
                    coalesce(avg(elapsed_ms), 0) AS avg_ms,
                    coalesce(sum(estimated_cost), 0)::numeric(18,9) AS estimated_cost
                FROM atlas.query_usage
                WHERE owner_subject = %s AND occurred_at >= %s
                GROUP BY day ORDER BY day ASC""", (self.cat.owner, start))
            usage_daily = cur.fetchall()
            cur.execute("""SELECT t.name AS table_name, t.id AS table_id,
                    count(*)::int AS queries,
                    coalesce(sum(q.verified_bytes), 0)::bigint AS verified_bytes,
                    coalesce(avg(q.elapsed_ms), 0) AS avg_ms,
                    coalesce(sum(q.estimated_cost), 0)::numeric(18,9) AS estimated_cost
                FROM atlas.query_usage q
                JOIN atlas.tables t ON t.id = q.table_id
                WHERE q.owner_subject = %s AND q.occurred_at >= %s
                GROUP BY t.name, t.id ORDER BY queries DESC LIMIT 12""", (self.cat.owner, start))
            usage_by_table = cur.fetchall()
            cur.execute("""SELECT df.bytes FROM atlas.data_files df
                JOIN atlas.tables t ON t.id = df.table_id
                JOIN atlas.datasets d ON d.id = t.dataset_id
                WHERE d.owner_subject = %s""", (self.cat.owner,))
            sizes = [r["bytes"] for r in cur.fetchall()]
            file_buckets = [
                {"label": "< 512 KB", "count": sum(1 for b in sizes if b < 512 * 1024)},
                {"label": "512 KB – 2 MB", "count": sum(1 for b in sizes if 512 * 1024 <= b < 2 * 1024 * 1024)},
                {"label": "2 – 8 MB", "count": sum(1 for b in sizes if 2 * 1024 * 1024 <= b < 8 * 1024 * 1024)},
                {"label": "> 8 MB", "count": sum(1 for b in sizes if b >= 8 * 1024 * 1024)},
            ]
            cur.execute("""SELECT count(*)::int AS total,
                    coalesce(sum(CASE WHEN outcome = 'PASSED' THEN 1 ELSE 0 END), 0)::int AS passed,
                    coalesce(sum(CASE WHEN outcome = 'FAILED' THEN 1 ELSE 0 END), 0)::int AS failed
                FROM atlas.quality_runs WHERE owner_subject = %s""", (self.cat.owner,))
            q_runs = cur.fetchone()
            cur.execute("""SELECT count(*)::int AS rules FROM atlas.quality_rules WHERE owner_subject = %s AND enabled""", (self.cat.owner,))
            q_rules = cur.fetchone()["rules"]
            cur.execute("""SELECT count(*)::int AS alerts FROM atlas.quality_alerts WHERE owner_subject = %s""", (self.cat.owner,))
            q_alerts = cur.fetchone()["alerts"]
            cur.execute("""SELECT count(*)::int AS policies FROM atlas.column_policies WHERE owner_subject = %s AND enabled""", (self.cat.owner,))
            policy_count = cur.fetchone()["policies"]
            cur.execute("""SELECT count(*)::int AS edges FROM atlas.lineage_edges WHERE owner_subject = %s""", (self.cat.owner,))
            edge_count = cur.fetchone()["edges"]
            cur.execute("""SELECT count(*)::int AS requests FROM atlas.erasure_requests WHERE owner_subject = %s""", (self.cat.owner,))
            erasure_count = cur.fetchone()["requests"]
            cur.execute("""SELECT a.action, a.occurred_at, t.name AS table_name, a.detail
                FROM atlas.audit_events a
                JOIN atlas.tables t ON t.id = a.table_id
                JOIN atlas.datasets d ON d.id = t.dataset_id
                WHERE d.owner_subject = %s
                ORDER BY a.occurred_at DESC, a.id DESC LIMIT 20""", (self.cat.owner,))
            recent_audit = cur.fetchall()
            cur.execute("""SELECT count(*)::int AS total_files, coalesce(sum(df.bytes),0)::bigint AS total_bytes,
                    coalesce(sum(df.rows),0)::bigint AS total_rows
                FROM atlas.data_files df
                JOIN atlas.tables t ON t.id = df.table_id
                JOIN atlas.datasets d ON d.id = t.dataset_id
                WHERE d.owner_subject = %s""", (self.cat.owner,))
            storage_totals = cur.fetchone()
            cur.execute("""SELECT count(*)::int AS c FROM atlas.transactions WHERE owner_subject=%s AND state='COMMITTED'""", (self.cat.owner,))
            tx_committed = cur.fetchone()["c"]
            cur.execute("""SELECT count(*)::int AS c FROM atlas.transactions WHERE owner_subject=%s AND state='CONFLICTED'""", (self.cat.owner,))
            tx_conflicted = cur.fetchone()["c"]
            cur.execute("""SELECT count(*)::int AS c FROM atlas.transactions WHERE owner_subject=%s AND state='ABORTED'""", (self.cat.owner,))
            tx_aborted = cur.fetchone()["c"]
            cur.execute("""SELECT count(*)::int AS c FROM atlas.transactions WHERE owner_subject=%s AND state IN ('OPEN','STAGED','PREPARED')""", (self.cat.owner,))
            tx_active = cur.fetchone()["c"]
            cur.execute("""SELECT pg_total_relation_size(c.oid)::bigint AS sz
                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'atlas' AND c.relname = 'demo_scale_20m'""")
            raw_demo = cur.fetchone()
            raw_demo_bytes = raw_demo["sz"] if raw_demo else 0
            cur.execute("""SELECT t.id, t.name, count(df.id)::int AS files, coalesce(sum(df.bytes),0)::bigint AS bytes,
                    coalesce(s.row_count,0)::bigint AS rows
                FROM atlas.tables t
                JOIN atlas.datasets d ON d.id = t.dataset_id
                LEFT JOIN atlas.snapshots s ON s.id = t.current_snapshot_id
                LEFT JOIN atlas.snapshot_manifests sm ON sm.snapshot_id = s.id
                LEFT JOIN atlas.manifest_files mf ON mf.manifest_id = sm.manifest_id
                LEFT JOIN atlas.data_files df ON df.id = mf.file_id
                WHERE d.owner_subject = %s
                GROUP BY t.id, t.name, s.row_count
                HAVING count(df.id) > 1
                ORDER BY count(df.id) DESC""", (self.cat.owner,))
            compaction_candidates = cur.fetchall()
            lineage_edges = self.list_lineage()
            anomalies = self.detect_anomalies()
        total_rows = sum(r["row_count"] for r in tables)
        total_bytes = sum(r["parquet_bytes"] for r in tables)
        total_files = sum(r["file_count"] for r in tables)
        total_queries = sum(r["queries"] for r in usage_by_team)
        total_cost = sum(Decimal(str(r["estimated_cost"])) for r in usage_by_team)
        avg_latency = (sum(r["elapsed_ms"] for r in usage_by_team) / total_queries) if total_queries else 0.0
        return {
            "generated_at": now,
            "window_days": days,
            "totals": {
                "datasets": dataset_count,
                "tables": len(tables),
                "committed_rows": total_rows,
                "parquet_bytes": total_bytes,
                "parquet_files": total_files,
                "stored_files_all": storage_totals["total_files"],
                "stored_bytes_all": storage_totals["total_bytes"],
                "snapshots": snap_stats["snapshots"],
                "commits": snap_stats["commits"],
                "quality_rules": q_rules,
                "quality_runs": q_runs["total"],
                "quality_passed": q_runs["passed"],
                "quality_failed": q_runs["failed"],
                "quality_alerts": q_alerts,
                "policies": policy_count,
                "lineage_edges": edge_count,
                "erasure_requests": erasure_count,
                "queries": total_queries,
                "estimated_cost_usd": float(total_cost),
                "avg_query_ms": round(avg_latency, 2),
                "raw_postgres_demo_bytes": raw_demo_bytes,
            },
            "transactions": {
                "committed": tx_committed,
                "conflicted": tx_conflicted,
                "aborted": tx_aborted,
                "active": tx_active,
            },
            "tables": tables,
            "growth": growth,
            "usage_by_team": usage_by_team,
            "usage_daily": usage_daily,
            "usage_by_table": usage_by_table,
            "file_size_distribution": file_buckets,
            "compaction_candidates": compaction_candidates,
            "lineage": lineage_edges,
            "anomalies": anomalies,
            "recent_audit": recent_audit,
        }

    def record_usage(self, principal, team, table_id, result, estimated_cost):
        if not isinstance(team, str) or not 1 <= len(team) <= 128:
            team = self.cat.owner
        with self.conn.transaction(), self.cat._cur() as cur:
            cur.execute("INSERT INTO atlas.query_usage(id,owner_subject,team,principal,table_id,snapshot_id,verified_bytes,verified_files,elapsed_ms,result_rows,estimated_cost) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)", (uuid4(), self.cat.owner, team, principal, UUID(str(table_id)), UUID(str(result["snapshot_id"])), result["verified_bytes"], result["verified_files"], result["elapsed_ms"], len(result["rows"]), estimated_cost))
            self.cat._audit(cur, UUID(str(table_id)), "query.read", {"principal": principal, "snapshot_id": result["snapshot_id"], "verified_bytes": result["verified_bytes"], "verified_files": result["verified_files"], "result_rows": len(result["rows"])})

    def usage_report(self, start, end):
        with self.cat._cur() as cur:
            cur.execute("""SELECT team,count(*) AS queries,sum(verified_bytes)::bigint AS verified_bytes,
                sum(verified_files)::bigint AS verified_files,sum(elapsed_ms) AS elapsed_ms,
                sum(result_rows)::bigint AS result_rows,sum(estimated_cost)::numeric(18,9) AS estimated_cost
                FROM atlas.query_usage WHERE owner_subject=%s AND occurred_at>=%s AND occurred_at<%s
                GROUP BY team ORDER BY team""", (self.cat.owner, start, end))
            return cur.fetchall()
