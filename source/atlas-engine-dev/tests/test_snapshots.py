import json,uuid,concurrent.futures,threading
from pathlib import Path
import pytest
import psycopg
from test_parquet_storage import env,ctx,rows,connect
from atlas.parquet_storage import ParquetStager,IntegrityError
from atlas.snapshots import SnapshotEngine,canonical,digest
from atlas.metadata import Catalog,Conflict,NotFound

def staged(ctx,n=24):
    c,cat,t,tx,o=ctx
    r=ParquetStager(cat,o).stage(tx.id,rows(n),batch_rows=4,file_rows=8)
    return SnapshotEngine(cat,o),r

def test_canonical():
    assert canonical({"z":1,"a":"é"})==b'{"a":"\xc3\xa9","z":1}'
    assert digest(canonical({"b":2,"a":1}))==digest(canonical({"a":1,"b":2}))
    with pytest.raises(ValueError):canonical({"bad":float("nan")})

def test_segmented_prepare_and_reconstruct(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx)
    p=e.prepare(tx.id,segment_files=1)
    assert p.revision==1 and p.parent_id==t.current_snapshot_id and p.row_count==24 and p.file_count==3
    assert e.reconstruct_prepared(tx.id)==(p,r.files)
    assert c.execute("SELECT count(*) FROM atlas.prepared_manifests WHERE transaction_id=%s",(tx.id,)).fetchone()==(3,)
    assert cat.get_table(t.id).revision==0 and cat.get_snapshot(t.id).row_count==0
    assert cat.get_transaction(tx.id).state=="STAGED" and len(cat.snapshots(t.id))==1
    assert e.reconstruct_committed(t.id)==()
    assert e.prepare(tx.id)==p
    assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(t.id,)).fetchone()==(0,)

def test_no_ready_stage(ctx):
    c,cat,t,tx,o=ctx
    with pytest.raises(Conflict):SnapshotEngine(cat,o).prepare(tx.id)

def test_cross_owner(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx);e.prepare(tx.id)
    other=SnapshotEngine(Catalog(c,"stranger"),o)
    with pytest.raises(NotFound):other.reconstruct_prepared(tx.id)
    with pytest.raises(NotFound):other.reconstruct_committed(t.id)

@pytest.mark.parametrize("limit",[0,1001,True])
def test_segment_limit(ctx,limit):
    c,cat,t,tx,o=ctx;e,r=staged(ctx)
    with pytest.raises(ValueError):e.prepare(tx.id,limit)

@pytest.mark.parametrize("target",["manifest","snapshot"])
@pytest.mark.parametrize("mode",["missing","corrupted"])
def test_metadata_damage(ctx,target,mode):
    c,cat,t,tx,o=ctx;e,r=staged(ctx);p=e.prepare(tx.id)
    if target=="snapshot":key=p.path
    else:key=c.execute("SELECT m.path FROM atlas.manifests m JOIN atlas.prepared_manifests s ON m.id=s.manifest_id WHERE s.transaction_id=%s LIMIT 1",(tx.id,)).fetchone()[0]
    if mode=="missing":o.client.delete_object(Bucket=o.bucket,Key=key)
    else:
        body=o.client.get_object(Bucket=o.bucket,Key=key)["Body"]
        try:b=bytearray(body.read())
        finally:body.close()
        b[-1]^=1;o.client.put_object(Bucket=o.bucket,Key=key,Body=bytes(b))
    with pytest.raises(IntegrityError):e.reconstruct_prepared(tx.id)
    assert cat.get_table(t.id).revision==0

def test_missing_parquet_prevents_prepare(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx);o.client.delete_object(Bucket=o.bucket,Key=r.files[0].path)
    with pytest.raises(IntegrityError):e.prepare(tx.id)
    assert e._prep(tx.id) is None

def test_invalid_staged_count(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx)
    c.execute("UPDATE atlas.storage_batches SET row_count=999 WHERE transaction_id=%s",(tx.id,))
    with pytest.raises(IntegrityError):e.prepare(tx.id)

def test_expired_preparation(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx)
    c.execute("UPDATE atlas.transactions SET created_at=clock_timestamp()-interval '2 hours',expires_at=clock_timestamp()-interval '1 hour' WHERE id=%s",(tx.id,))
    with pytest.raises(Conflict):e.prepare(tx.id)

def publish_fixture(c,p):
    # Only in disposable test database: seed committed metadata for historical read tests.
    # Not an implementation or test of the Phase 02E commit protocol.
    with c.transaction():
        c.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,%s,%s,%s,'append',%s)",(p.snapshot_id,p.table_id,p.revision,p.parent_id,p.schema_id,p.row_count))
        c.execute("INSERT INTO atlas.snapshot_manifests(table_id,snapshot_id,manifest_id,ordinal) SELECT table_id,%s,manifest_id,ordinal FROM atlas.prepared_manifests WHERE transaction_id=%s",(p.snapshot_id,p.transaction_id))
        c.execute("INSERT INTO atlas.commit_records(transaction_id,table_id,snapshot_id,revision) VALUES (%s,%s,%s,%s)",(p.transaction_id,p.table_id,p.snapshot_id,p.revision))
        c.execute("UPDATE atlas.transactions SET state='COMMITTED' WHERE id=%s",(p.transaction_id,))
        c.execute("UPDATE atlas.tables SET revision=%s,current_snapshot_id=%s WHERE id=%s",(p.revision,p.snapshot_id,p.table_id))

def test_historical_append_references(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx);p=e.prepare(tx.id,1);publish_fixture(c,p)
    assert e.reconstruct_committed(t.id)==r.files
    tx2=cat.begin(t.id,"append","next",{})
    r2=ParquetStager(cat,o).stage(tx2.id,rows(5))
    p2=e.prepare(tx2.id,2)
    assert p2.parent_id==p.snapshot_id and p2.revision==2 and p2.row_count==29
    assert e.reconstruct_prepared(tx2.id)[1]==r.files+r2.files
    assert e.reconstruct_committed(t.id,p.snapshot_id)==r.files
    assert e.reconstruct_committed(t.id,t.current_snapshot_id)==()
    assert cat.get_table(t.id).revision==1
    publish_fixture(c,p2)
    assert e.reconstruct_committed(t.id)==r.files+r2.files
    assert e.reconstruct_committed(t.id,p.snapshot_id)==r.files

def test_stale_parent(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx)
    tx2=cat.begin(t.id,"append","another",{})
    ParquetStager(cat,o).stage(tx2.id,rows(3))
    p=e.prepare(tx2.id);publish_fixture(c,p)
    with pytest.raises(Conflict):e.prepare(tx.id)

def test_concurrent_prepare(ctx):
    c,cat,t,tx,o=ctx;e,r=staged(ctx);b=threading.Barrier(2)
    def run(_):
        with connect(c.info.dbname) as conn:
            b.wait(timeout=10)
            return SnapshotEngine(Catalog(conn,cat.owner),o).prepare(tx.id).snapshot_id
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:ids=list(ex.map(run,range(2)))
    assert len(set(ids))==1
    assert c.execute("SELECT count(*) FROM atlas.snapshot_preparations WHERE transaction_id=%s",(tx.id,)).fetchone()==(1,)
    assert cat.get_table(t.id).revision==0
