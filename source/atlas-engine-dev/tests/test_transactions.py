import concurrent.futures,threading,subprocess,sys,signal,time
from uuid import uuid4
import pytest
from test_parquet_storage import env,ctx,rows,connect
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.parquet_storage import ParquetStager,IntegrityError
from atlas.snapshots import SnapshotEngine
from atlas.transactions import Transactions

def ready(ctx,n=24):
    c,cat,t,tx,o=ctx
    r=ParquetStager(cat,o).stage(tx.id,rows(n),file_rows=8)
    e=Transactions(cat,o);p=e.snapshots.prepare(tx.id,2)
    return e,p,r

def test_publish_and_replay(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx)
    result=e.commit(tx.id)
    assert result.snapshot_id==p.snapshot_id and result.revision==1
    assert e.commit(tx.id)==result==e.recover(tx.id)
    assert cat.get_transaction(tx.id).state=="COMMITTED"
    assert cat.get_table(t.id).revision==1 and cat.get_snapshot(t.id).row_count==24
    assert e.snapshots.reconstruct_committed(t.id)==r.files
    assert e.snapshots.reconstruct_committed(t.id,t.current_snapshot_id)==()
    assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(t.id,)).fetchone()==(1,)
    assert c.execute("SELECT count(*) FROM atlas.audit_events WHERE table_id=%s AND action='transaction.commit'",(t.id,)).fetchone()==(1,)

def test_second_append(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);e.commit(tx.id)
    tx2=cat.begin(t.id,"append","second",{})
    r2=ParquetStager(cat,o).stage(tx2.id,rows(9));p2=e.snapshots.prepare(tx2.id)
    e.commit(tx2.id)
    assert cat.get_snapshot(t.id).row_count==33 and cat.get_table(t.id).revision==2
    assert e.snapshots.reconstruct_committed(t.id)==r.files+r2.files
    assert e.snapshots.reconstruct_committed(t.id,p.snapshot_id)==r.files
    assert p2.parent_id==p.snapshot_id

def test_open_rejected(ctx):
    c,cat,t,tx,o=ctx;e=Transactions(cat,o)
    with pytest.raises(Conflict):e.commit(tx.id)
    assert e.recover(tx.id).state=="OPEN"

def test_unprepared_rejected(ctx):
    c,cat,t,tx,o=ctx;ParquetStager(cat,o).stage(tx.id,rows(3));e=Transactions(cat,o)
    with pytest.raises(NotFound):e.commit(tx.id)
    assert cat.get_table(t.id).revision==0

@pytest.mark.parametrize("stage",[False,True])
def test_abort(ctx,stage):
    c,cat,t,tx,o=ctx;e=ready(ctx)[0] if stage else Transactions(cat,o)
    assert e.abort(tx.id).state=="ABORTED"
    assert e.abort(tx.id).state=="ABORTED"
    with pytest.raises(Conflict):e.commit(tx.id)
    assert cat.get_table(t.id).revision==0

def test_committed_abort_rejected(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);e.commit(tx.id)
    with pytest.raises(Conflict):e.abort(tx.id)
    assert e.expire(tx.id).state=="COMMITTED"

@pytest.mark.parametrize("method",["commit","expire","abort"])
def test_expired(ctx,method):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx)
    c.execute("UPDATE atlas.transactions SET created_at=clock_timestamp()-interval '2 hours',expires_at=clock_timestamp()-interval '1 hour' WHERE id=%s",(tx.id,))
    if method=="commit":
        with pytest.raises(Conflict,match="EXPIRED"):e.commit(tx.id)
    else:assert getattr(e,method)(tx.id).state=="EXPIRED"
    assert e.recover(tx.id).state=="EXPIRED" and cat.get_table(t.id).revision==0

def test_not_yet_expired(ctx):
    c,cat,t,tx,o=ctx;e=Transactions(cat,o);assert e.expire(tx.id).state=="OPEN"

def test_owner_isolation(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);other=Transactions(Catalog(c,"stranger"),o)
    for fn in (other.commit,other.recover,other.abort,other.expire):
        with pytest.raises(NotFound):fn(tx.id)

def test_missing_object_blocks_commit(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);o.client.delete_object(Bucket=o.bucket,Key=r.files[0].path)
    with pytest.raises(IntegrityError):e.commit(tx.id)
    assert cat.get_transaction(tx.id).state=="STAGED" and cat.get_table(t.id).revision==0

def test_corrupt_metadata_blocks_commit(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);o.client.put_object(Bucket=o.bucket,Key=p.path,Body=b"bad")
    with pytest.raises(IntegrityError):e.commit(tx.id)
    assert cat.get_table(t.id).revision==0

def test_ten_competing_writers(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx,8);ids=[tx.id]
    for i in range(9):
        x=cat.begin(t.id,"append","writer-"+str(i),{})
        ParquetStager(cat,o).stage(x.id,rows(8));e.snapshots.prepare(x.id);ids.append(x.id)
    barrier=threading.Barrier(10)
    def writer(tid):
        with connect(c.info.dbname) as conn:
            z=Transactions(Catalog(conn,cat.owner),o);barrier.wait(timeout=15)
            try:return ("COMMITTED",z.commit(tid).snapshot_id)
            except Conflict:return (z.recover(tid).state,None)
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:out=list(pool.map(writer,ids))
    assert sum(x[0]=="COMMITTED" for x in out)==1 and sum(x[0]=="CONFLICTED" for x in out)==9
    assert cat.get_snapshot(t.id).row_count==8 and cat.get_table(t.id).revision==1
    assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(t.id,)).fetchone()==(1,)
    retry=cat.begin(t.id,"append","explicit-retry",{})
    ParquetStager(cat,o).stage(retry.id,rows(8));e.snapshots.prepare(retry.id);e.commit(retry.id)
    assert cat.get_snapshot(t.id).row_count==16

def test_same_transaction_concurrent(ctx):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);barrier=threading.Barrier(4)
    def writer(_):
        with connect(c.info.dbname) as conn:
            barrier.wait(timeout=10)
            return Transactions(Catalog(conn,cat.owner),o).commit(tx.id)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:out=list(pool.map(writer,range(4)))
    assert all(x==out[0] for x in out)
    assert cat.get_snapshot(t.id).row_count==24

def test_abort_during_verification(ctx,monkeypatch):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx);original=o.download_verified;called=False
    def check(*args):
        nonlocal called
        if not called:
            called=True
            with connect(c.info.dbname) as conn:Transactions(Catalog(conn,cat.owner),o).abort(tx.id)
        return original(*args)
    monkeypatch.setattr(o,"download_verified",check)
    with pytest.raises(Conflict,match="ABORTED"):e.commit(tx.id)
    assert cat.get_table(t.id).revision==0

CHILD="""
import os,sys,signal
from uuid import UUID
from test_parquet_storage import connect
from atlas.metadata import Catalog
from atlas.parquet_storage import Objects
from atlas.transactions import Transactions
name,owner,bucket,tid,mode=sys.argv[1:]
with connect(name) as c:
    cat=Catalog(c,owner)
    e=Transactions(cat,Objects(bucket=bucket))
    if mode=='before':
        original=cat._audit
        def audit(cur,table,action,detail):
            original(cur,table,action,detail)
            if action=='transaction.commit':
                os.kill(os.getpid(),signal.SIGKILL)
        cat._audit=audit
    e.commit(UUID(tid))
    os.kill(os.getpid(),signal.SIGKILL)
"""
@pytest.mark.parametrize("mode",["before","after"])
def test_real_process_crash(ctx,mode):
    c,cat,t,tx,o=ctx;e,p,r=ready(ctx)
    import os
    env=dict(os.environ);env["PYTHONPATH"]="/app/src:/app/tests"
    child=subprocess.run([sys.executable,"-c",CHILD,c.info.dbname,cat.owner,o.bucket,str(tx.id),mode],env=env,timeout=30,capture_output=True)
    assert child.returncode==-signal.SIGKILL,child.stderr.decode()
    if mode=="before":
        # PostgreSQL may need a moment to notice the killed connection; acquire row lock.
        with c.transaction():c.execute("SELECT id FROM atlas.tables WHERE id=%s FOR UPDATE",(t.id,))
        assert cat.get_table(t.id).revision==0 and e.recover(tx.id).state=="STAGED"
        assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(t.id,)).fetchone()==(0,)
    else:
        assert cat.get_table(t.id).revision==1 and e.recover(tx.id).snapshot_id==p.snapshot_id
    assert e.commit(tx.id).snapshot_id==p.snapshot_id
    assert cat.get_snapshot(t.id).row_count==24
    assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(t.id,)).fetchone()==(1,)
