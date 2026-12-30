import concurrent.futures,threading,subprocess,sys,os,signal
from uuid import uuid4
from datetime import timedelta
import pytest
from test_parquet_storage import env,ctx,rows,connect
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.transactions import Transactions
from atlas.parquet_storage import ParquetStager,IntegrityError,Objects
from atlas.maintenance import Maintenance
from atlas.coordination import Reader,table_guard
from atlas.query import QueryEngine
from atlas.schema import SchemaEngine

def publish(cat,t,tx,o,n=24,file_rows=8):
    r=ParquetStager(cat,o).stage(tx.id,rows(n),file_rows=file_rows)
    e=Transactions(cat,o);e.snapshots.prepare(tx.id);return e.commit(tx.id),r

@pytest.fixture
def ready(ctx):
    c,cat,t,tx,o=ctx;r,stage=publish(cat,t,tx,o)
    return c,cat,t,tx,o,r,stage,Maintenance(cat,o)

def test_compact(ready):
    c,cat,t,tx,o,r,stage,m=ready
    q=QueryEngine(cat,o);before=q.execute(t.id,{"limit":100})["rows"]
    result=m.compact(t.id,"compact",expected_revision=1)
    assert result.revision==2 and m.compact(t.id,"compact",expected_revision=1)==result
    assert len(m.engine.reconstruct_committed(t.id))==1
    assert m.engine.reconstruct_committed(t.id,r.snapshot_id)==stage.files
    assert q.execute(t.id,{"limit":100})["rows"]==before
    assert q.execute(t.id,{"limit":100},revision=1)["rows"]==before
    assert cat.get_snapshot(t.id).row_count==24
    assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(t.id,)).fetchone()==(2,)

def test_restore(ready):
    c,cat,t,tx,o,r,stage,m=ready
    x=cat.begin(t.id,"append","second",{});publish(cat,t,x,o,5)
    a=m.restore(t.id,r.snapshot_id,"restore",expected_revision=2)
    assert a.revision==3 and m.restore(t.id,r.snapshot_id,"restore",expected_revision=2)==a
    q=QueryEngine(cat,o);spec={"aggregates":[{"op":"count","alias":"n"}]}
    assert q.execute(t.id,spec)["rows"]==[[24]] and q.execute(t.id,spec,revision=2)["rows"]==[[29]]
    assert m.restore(t.id,t.current_snapshot_id,"empty").revision==4
    assert q.execute(t.id,spec)["rows"]==[[0]] and q.execute(t.id,spec,revision=3)["rows"]==[[24]]

def test_restore_schema(ready):
    c,cat,t,tx,o,r,stage,m=ready
    s=SchemaEngine(cat,o);s.evolve(t.id,[{"op":"add","name":"extra","type":"utf8"}],"add")
    m.restore(t.id,r.snapshot_id,"old")
    assert [x.name for x in cat.columns(t.id)]==["id","region","amount"]
    assert cat.get_table(t.id).next_field_id==5
    s.evolve(t.id,[{"op":"add","name":"extra","type":"utf8"}],"again")
    assert cat.columns(t.id)[-1].field_id==5
    assert cat.get_schema(t.id).version==3

def test_mixed_compaction(ready):
    c,cat,t,tx,o,r,stage,m=ready
    s=SchemaEngine(cat,o);s.evolve(t.id,[{"op":"rename","name":"id","new_name":"num"},{"op":"add","name":"extra","type":"utf8"}],"evolve")
    x=cat.begin(t.id,"append","new",{})
    ParquetStager(cat,o).stage(x.id,[{"num":99,"region":"new","amount":5,"extra":"yes"}])
    a=Transactions(cat,o);a.snapshots.prepare(x.id);a.commit(x.id)
    q=QueryEngine(cat,o);before=q.execute(t.id,{"limit":100})["rows"]
    m.compact(t.id,"mix")
    fs=m.engine.reconstruct_committed(t.id)
    assert len(fs)==1 and fs[0].schema_id==cat.get_table(t.id).current_schema_id
    assert q.execute(t.id,{"limit":100})["rows"]==before

def test_exact_duplicates_nulls(ctx):
    c,cat,t,tx,o=ctx
    data=[{"id":1,"region":None,"amount":2.0},{"id":1,"region":None,"amount":2.0},{"id":1,"region":"x","amount":2.0}]
    ParquetStager(cat,o).stage(tx.id,data,file_rows=1)
    e=Transactions(cat,o);e.snapshots.prepare(tx.id);e.commit(tx.id)
    Maintenance(cat,o).compact(t.id,"compact")
    assert QueryEngine(cat,o).execute(t.id,{})["rows"]==[[1,"x",2.0],[1,None,2.0],[1,None,2.0]]

def test_mismatch_rejected(ready):
    c,cat,t,tx,o,r,stage,m=ready
    x=cat.begin(t.id,"compact","bad",{"file_rows":250000})
    ParquetStager(cat,o,maintenance=True).stage(x.id,[{"id":999,"region":None,"amount":1}]*24)
    with pytest.raises(IntegrityError,match="logical"):m.compact(t.id,"bad")
    assert cat.get_table(t.id).revision==1

def test_reader_fence(ready):
    c,cat,t,tx,o,r,stage,m=ready
    with Reader(cat,t.id,r.snapshot_id,ttl=10) as lease:
        lease.check();lease.renew()
        with connect(c.info.dbname) as other:
            with pytest.raises(Conflict):Maintenance(Catalog(other,cat.owner),o).reconcile(t.id,delete=True,grace_seconds=0)
        c.execute("UPDATE atlas.reader_leases SET expires_at=clock_timestamp() WHERE id=%s",(lease.id,))
        with pytest.raises(Conflict):lease.check()
        with pytest.raises(Conflict):lease.renew()
    assert c.execute("SELECT count(*) FROM atlas.reader_leases WHERE table_id=%s",(t.id,)).fetchone()==(0,)

def test_query_lost_lease(ready,monkeypatch):
    c,cat,t,tx,o,r,stage,m=ready
    original=o.download_verified
    def download(*args):
        c.execute("DELETE FROM atlas.reader_leases WHERE table_id=%s",(t.id,))
        return original(*args)
    monkeypatch.setattr(o,"download_verified",download)
    with pytest.raises(Conflict,match="lease lost"):QueryEngine(cat,o).execute(t.id,{})

def test_orphan_gc(ready):
    c,cat,t,tx,o,r,stage,m=ready
    m.compact(t.id,"compact")
    orphan=f"tables/{t.id}/data/{uuid4()}.parquet";unknown=f"tables/{t.id}/unknown"
    o.client.put_object(Bucket=o.bucket,Key=orphan,Body=b"orphan")
    o.client.put_object(Bucket=o.bucket,Key=unknown,Body=b"unrecognized")
    a=m.reconcile(t.id,delete=True,grace_seconds=0)
    assert a["deleted"]==[] and a["unregistered"]==1
    b=m.reconcile(t.id,delete=True,grace_seconds=0)
    assert b["deleted"]==[orphan] and unknown in b["unknown"]
    assert m.reconcile(t.id,grace_seconds=0)["unregistered"]==0
    assert len(m.engine.reconstruct_committed(t.id,r.snapshot_id))==3
    assert QueryEngine(cat,o).execute(t.id,{"aggregates":[{"op":"count","alias":"n"}]},revision=1)["rows"]==[[24]]
    assert c.execute("SELECT state FROM atlas.gc_events WHERE path=%s ORDER BY created_at",(orphan,)).fetchall()==[("INTENT",),("DELETED",)]

def test_gc_preserves_staging(ctx):
    c,cat,t,tx,o=ctx
    r=ParquetStager(cat,o).stage(tx.id,rows(5))
    Transactions(cat,o).snapshots.prepare(tx.id)
    Transactions(cat,o).abort(tx.id)
    m=Maintenance(cat,o)
    report=m.reconcile(t.id,delete=True,grace_seconds=0)
    assert report["unregistered"]==0 and report["terminal_staged_files_retained"]==len(r.files)
    assert m.reconcile(t.id,delete=True,grace_seconds=0)["deleted"]==[]
    for f in r.files:o.client.head_object(Bucket=o.bucket,Key=f.path)

def test_gc_non_test_bucket(ctx):
    c,cat,t,tx,o=ctx
    with pytest.raises(Conflict,match="test-only"):Maintenance(cat,Objects(o.client,"atlas-warehouse")).reconcile(t.id,delete=True,grace_seconds=3600)

def test_writer_fence(ctx):
    c,cat,t,tx,o=ctx
    with table_guard(c,t.id):
        with connect(c.info.dbname) as other:
            m=Maintenance(Catalog(other,cat.owner),o)
            with pytest.raises(Conflict):m.recover(tx.id)
            with pytest.raises(Conflict):m.reconcile(t.id,delete=True,grace_seconds=0)

def test_concurrent_compact_append(ready,monkeypatch):
    c,cat,t,tx,o,r,stage,m=ready
    original=m._equal
    def equal(*args):
        original(*args)
        with connect(c.info.dbname) as other:
            a=Catalog(other,cat.owner);x=a.begin(t.id,"append","competing",{});publish(a,t,x,o,5)
    monkeypatch.setattr(m,"_equal",equal)
    with pytest.raises(Conflict):m.compact(t.id,"compete")
    assert cat.get_snapshot(t.id).row_count==29
    assert c.execute("SELECT state FROM atlas.transactions WHERE table_id=%s AND operation='compact'",(t.id,)).fetchone()==("CONFLICTED",)

CHILD="""
import os,sys,signal
from uuid import UUID
from test_parquet_storage import connect,rows
from atlas.metadata import Catalog
from atlas.parquet_storage import Objects,ParquetStager
from atlas.maintenance import Maintenance
db,owner,bucket,tid,txid,mode=sys.argv[1:]
with connect(db) as c:
    cat=Catalog(c,owner);o=Objects(bucket=bucket);m=Maintenance(cat,o)
    if mode=='stage':
        s=ParquetStager(cat,o);original=s._register
        def crash(*a):
            original(*a);os.kill(os.getpid(),signal.SIGKILL)
        s._register=crash;s.stage(UUID(txid),rows(20),file_rows=8)
    else:
        if mode=='before':
            original=cat._audit
            def audit(cur,table,action,detail):
                original(cur,table,action,detail)
                if action=='compact.commit':os.kill(os.getpid(),signal.SIGKILL)
            cat._audit=audit
        m.compact(UUID(tid),'crash')
    os.kill(os.getpid(),signal.SIGKILL)
"""
def kill_worker(c,cat,t,tx,o,mode):
    env=dict(os.environ);env["PYTHONPATH"]="/app/src:/app/tests"
    proc=subprocess.run([sys.executable,"-c",CHILD,c.info.dbname,cat.owner,o.bucket,str(t.id),str(tx.id),mode],env=env,capture_output=True,timeout=30)
    assert proc.returncode==-signal.SIGKILL,proc.stderr.decode()

def test_recover_killed_stager(ctx):
    c,cat,t,tx,o=ctx;kill_worker(c,cat,t,tx,o,"stage")
    m=Maintenance(cat,o)
    assert m.recover(tx.id).state=="ABORTED"
    assert c.execute("SELECT state FROM atlas.storage_batches WHERE transaction_id=%s",(tx.id,)).fetchone()==("FAILED",)
    assert cat.get_snapshot(t.id).row_count==0

@pytest.mark.parametrize("mode",["before","after"])
def test_compaction_crash(ready,mode):
    c,cat,t,tx,o,r,stage,m=ready;kill_worker(c,cat,t,tx,o,mode)
    x=c.execute("SELECT id FROM atlas.transactions WHERE table_id=%s AND operation='compact'",(t.id,)).fetchone()[0]
    with c.transaction():c.execute("SELECT id FROM atlas.tables WHERE id=%s FOR UPDATE",(t.id,))
    if mode=="before":
        assert cat.get_table(t.id).revision==1 and m.recover(x).state=="STAGED"
    else:assert m.recover(x).revision==2
    result=m.compact(t.id,"crash")
    assert result.revision==2 and cat.get_snapshot(t.id).row_count==24
    assert len(m.engine.reconstruct_committed(t.id))==1

def test_owner(ready):
    c,cat,t,tx,o,r,stage,m=ready;other=Maintenance(Catalog(c,"stranger"),o)
    with pytest.raises(NotFound):other.compact(t.id,"x")
    with pytest.raises(NotFound):other.restore(t.id,r.snapshot_id,"x")
    with pytest.raises(NotFound):other.reconcile(t.id)
