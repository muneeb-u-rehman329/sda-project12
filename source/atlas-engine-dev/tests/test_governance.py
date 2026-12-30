import uuid
from datetime import datetime, timedelta, timezone

import pytest
from test_parquet_storage import ctx, rows
from atlas.governance import Governance
from atlas.metadata import Catalog, Conflict, NotFound
from atlas.models import FieldSpec, LogicalType
from atlas.parquet_storage import ParquetStager
from atlas.query import QueryEngine, PolicyDenied, ErasureBlocked
from atlas.transactions import Transactions


def publish(cat, table, objects, count=12, key="gov-publish"):
    tx=cat.begin(table.id,"append",key,{})
    ParquetStager(cat,objects).stage(tx.id,rows(count),file_rows=4)
    engine=Transactions(cat,objects)
    engine.snapshots.prepare(tx.id)
    return engine.commit(tx.id)


def test_lineage_impact_and_cycle(ctx):
    conn,cat,root,tx,objects=ctx
    ds=root.dataset_id
    mid=cat.create_table(ds,"Middle",[FieldSpec("id",LogicalType.INT64,False)])
    leaf=cat.create_table(ds,"Leaf",[FieldSpec("id",LogicalType.INT64,False)])
    gov=Governance(cat)
    r1=gov.add_lineage(root.id,cat.get_snapshot(root.id).id,mid.id,cat.get_snapshot(mid.id).id,[{"source_field_id":1,"target_field_id":1}],"editor")
    r2=gov.add_lineage(mid.id,cat.get_snapshot(mid.id).id,leaf.id,cat.get_snapshot(leaf.id).id,[{"source_field_id":1,"target_field_id":1}],"editor")
    impact=gov.lineage_impact(root.id)
    assert {n["id"] for n in impact["nodes"]}=={str(mid.id),str(leaf.id)}
    with pytest.raises(Conflict):
        gov.add_lineage(leaf.id,cat.get_snapshot(leaf.id).id,root.id,cat.get_snapshot(root.id).id,[{"source_field_id":1,"target_field_id":1}],"editor")
    assert r1["id"] and r2["id"]
    with pytest.raises(NotFound):
        Governance(Catalog(conn,"other-owner")).lineage_impact(root.id)


def test_quality_checks_are_snapshot_pinned_and_alert(ctx):
    conn,cat,table,tx,objects=ctx
    publish(cat,table,objects,12)
    gov=Governance(cat)
    gov.create_quality_rule(table.id,"all ids present","not_null",field_id=1)
    gov.create_quality_rule(table.id,"unique ids","unique",field_id=1)
    gov.create_quality_rule(table.id,"no null region","not_null",field_id=2,threshold=0)
    run=gov.run_quality(table.id)
    assert run["outcome"]=="FAILED"
    results=run["results"]
    assert sum(not r["passed"] for r in results)==1
    assert conn.execute("SELECT count(*) FROM atlas.quality_alerts WHERE run_id=%s",(run["id"],)).fetchone()[0]==1
    assert gov.quality_runs(table.id)[0]["snapshot_id"]==cat.get_snapshot(table.id).id


def test_column_deny_mask_and_side_channel_rejection(ctx):
    conn,cat,table,tx,objects=ctx
    publish(cat,table,objects,12)
    gov=Governance(cat)
    gov.create_policy(table.id,2,"analyst","null")
    q=QueryEngine(cat,objects)
    result=q.execute(table.id,{"select":["id","region"]},principal="analyst")
    assert result["rows"] and all(row[1] is None for row in result["rows"])
    with pytest.raises(PolicyDenied):
        q.execute(table.id,{"select":["id"],"filters":[{"column":"region","op":"eq","value":"North"}]},principal="analyst")
    with pytest.raises(PolicyDenied):
        q.execute(table.id,{"group_by":["region"],"aggregates":[{"op":"count","alias":"n"}]},principal="analyst")
    gov.create_policy(table.id,1,"restricted","deny")
    with pytest.raises(PolicyDenied):
        q.execute(table.id,{"select":["id"]},principal="restricted")


def test_erasure_request_blocks_root_and_lineage_descendants(ctx):
    conn,cat,root,tx,objects=ctx
    ds=root.dataset_id
    derived=cat.create_table(ds,"Derived",[FieldSpec("id",LogicalType.INT64,False)])
    gov=Governance(cat)
    gov.add_lineage(root.id,cat.get_snapshot(root.id).id,derived.id,cat.get_snapshot(derived.id).id,[{"source_field_id":1,"target_field_id":1}],"editor")
    fingerprint="a"*64
    request=gov.request_erasure(root.id,1,fingerprint,"editor")
    assert request["state"]=="PENDING" and request["physical_purge"]=="NOT_IMPLEMENTED"
    assert len(request["affected_table_ids"])==2
    for tid in (root.id,derived.id):
        with pytest.raises(ErasureBlocked):
            QueryEngine(cat,objects).execute(tid,{"limit":1})
    assert gov.erasure_status(request["id"])["subject_fingerprint"]==fingerprint


def test_usage_report_is_attributed_to_team_and_query_snapshot(ctx):
    conn,cat,table,tx,objects=ctx
    publish(cat,table,objects,4)
    result=QueryEngine(cat,objects).execute(table.id,{"select":["id"],"limit":2})
    gov=Governance(cat)
    gov.record_usage("analyst","team-red",table.id,result,0.0125)
    start=datetime.now(timezone.utc)-timedelta(days=1)
    end=datetime.now(timezone.utc)+timedelta(seconds=1)
    report=gov.usage_report(start,end)
    assert report[0]["team"]=="team-red"
    assert report[0]["queries"]==1
    assert report[0]["verified_bytes"]==result["verified_bytes"]
    assert float(report[0]["estimated_cost"])==pytest.approx(0.0125)
