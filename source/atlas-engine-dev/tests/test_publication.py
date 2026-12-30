import os,sys,time,signal,subprocess,threading,concurrent.futures
from dataclasses import replace
from uuid import uuid4
import pytest,psycopg
from test_ingestion_foundation import c
from test_uploads import ctx
from test_validation import vctx
from test_jobs import submit,run
from test_metadata import connect
from atlas.publication import Publisher
from atlas.jobs import Jobs,LeaseLost,Cancelled
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.uploads import UploadGateway
from atlas.parquet_storage import Objects,ParquetStager,IntegrityError
from atlas.transactions import Transactions
from atlas.query import QueryEngine

@pytest.fixture
def pub(vctx):
    c,o,g,q,v=vctx;w=Objects(bucket="atlas-storage-test-"+uuid4().hex[:12]);w.ensure()
    try:yield vctx,w,Publisher(g.cat,o,q,w)
    finally:
        for page in w.client.get_paginator("list_objects_v2").paginate(Bucket=w.bucket):
            for x in page.get("Contents",[]):w.client.delete_object(Bucket=w.bucket,Key=x["Key"])
        w.client.delete_bucket(Bucket=w.bucket)
def ready(pub):
    vctx,w,p=pub;j,a,t,s=submit(vctx);assert run(vctx,j)["state"]=="VALIDATED";return j,t,s
def assert_empty(pub,t):
    vctx,w,p=pub;c,*_=vctx
    assert p.cat.get_table(t.id).revision==0
    assert c.execute("SELECT count(*) FROM ingestion.receipts").fetchone()==(0,)
    assert c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(0,)
def test_publish_replay(pub):
    vctx,w,p=pub;c,*_=vctx;j,t,s=ready(pub);r=p.publish(j["id"])
    assert (r["accepted_rows"],r["rejected_rows"],r["revision"])==(2,3,1)
    assert p.publish(j["id"])==p.receipt(j["id"])==r
    assert Jobs(c).status("alice",j["id"])["state"]=="SUCCEEDED"
    assert QueryEngine(p.cat,w).execute(t.id,{"select":["value"],"sort":[{"column":"value","direction":"asc"}]})["rows"]==[[1],[2]]
    assert p.cat.get_snapshot(t.id,t.current_snapshot_id).row_count==0
    assert c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(1,)
    assert Jobs(c).cancel("alice",j["id"])["state"]=="SUCCEEDED"
def test_owner(pub):
    vctx,w,p=pub;c,o,g,q,v=vctx;j,t,s=ready(pub)
    other=Publisher(Catalog(c,"bob"),o,q,w)
    with pytest.raises(NotFound):other.publish(j["id"])
    with pytest.raises(NotFound):other.receipt(j["id"])
def test_unvalidated(pub):
    vctx,w,p=pub;j,a,t,s=submit(vctx)
    with pytest.raises(Conflict):p.publish(j["id"])
    assert_empty(pub,t)
def test_cancel_before_commit(pub,monkeypatch):
    vctx,w,p=pub;c,*_=vctx;j,t,s=ready(pub);orig=p.tx.commit
    def cancel(*args,**kwargs):
        with connect(c.info.dbname) as other:Jobs(other).cancel("alice",j["id"])
        return orig(*args,**kwargs)
    monkeypatch.setattr(p.tx,"commit",cancel)
    with pytest.raises(Cancelled):p.publish(j["id"])
    assert_empty(pub,t)
    assert Jobs(c).status("alice",j["id"])["state"]=="CANCELLED"
def test_generic_commit_blocked(pub):
    vctx,w,p=pub;c,*_=vctx;j,t,s=ready(pub)
    with p.slot():
        f,x=p._reserve(j["id"]);ParquetStager(p.cat,w).stage(f.transaction_id,p._rows(f,x));p.tx.snapshots.prepare(f.transaction_id)
        with pytest.raises(psycopg.errors.CheckViolation,match="atomic ingestion receipt"):p.tx.commit(f.transaction_id)
        assert_empty(pub,t)
        p._abort_active(j["id"])
    assert p.publish(j["id"])["accepted_rows"]==2
def test_fence(pub):
    vctx,w,p=pub;c,*_=vctx;j,t,s=ready(pub)
    with p.slot():
        f,x=p._reserve(j["id"])
        with c.transaction():
            with pytest.raises(LeaseLost):p.guard(replace(f,fence=uuid4()))
        p._abort_active(j["id"])
    assert_empty(pub,t)
def test_concurrent(pub,monkeypatch):
    vctx,w,p=pub;c,o,g,q,v=vctx;j,t,s=ready(pub);entered=threading.Event();release=threading.Event()
    def work():
        with connect(c.info.dbname) as other:
            x=Publisher(Catalog(other,"alice"),o,q,w);orig=x._rows
            def wait(*a):
                entered.set();assert release.wait(10);yield from orig(*a)
            x._rows=wait;return x.publish(j["id"])
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        f=pool.submit(work)
        try:
            assert entered.wait(10)
            with pytest.raises(Conflict,match="busy"):p.publish(j["id"])
        finally:release.set()
        r=f.result()
    assert p.publish(j["id"])==r
def test_external_writer(pub,monkeypatch):
    vctx,w,p=pub;c,*_=vctx;j,t,s=ready(pub);orig=p.tx.commit
    def compete(*args,**kwargs):
        with connect(c.info.dbname) as other:
            cat=Catalog(other,"alice");tx=cat.begin(t.id,"append","external",{})
            ParquetStager(cat,w).stage(tx.id,[{"value":99}]);tr=Transactions(cat,w);tr.snapshots.prepare(tx.id);tr.commit(tx.id)
        return orig(*args,**kwargs)
    p.tx.commit=compete
    with pytest.raises(Conflict):p.publish(j["id"])
    assert p.cat.get_snapshot(t.id).row_count==1
    assert p.receipt(j["id"]) is None and c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(1,)
@pytest.mark.parametrize("kind",["source","quarantine"])
def test_corruption(pub,kind):
    vctx,w,p=pub;c,o,g,q,v=vctx;j,t,s=ready(pub)
    if kind=="source":
        x=g.status(s.upload_id)["chunks"][0];o.client.put_object(Bucket=o.bucket,Key=x.path,Body=b"x"*x.bytes)
    else:
        a=Jobs(c).status("alice",j["id"])["attempts"][0]["id"];x=v._files(j["id"],a)[0];q.client.put_object(Bucket=q.bucket,Key=x["path"],Body=b"x"*x["bytes"])
    with pytest.raises(IntegrityError):p.publish(j["id"])
    assert_empty(pub,t)
def test_atomic_rollback(pub,monkeypatch):
    vctx,w,p=pub;c,*_=vctx;j,t,s=ready(pub);orig=p._atomic
    def fail(*args):
        orig(*args);raise RuntimeError("injected before transaction commit")
    p._atomic=fail
    with pytest.raises(RuntimeError):p.publish(j["id"])
    assert_empty(pub,t);assert Jobs(c).status("alice",j["id"])["state"]=="VALIDATED"
    p._atomic=orig;assert p.publish(j["id"])["accepted_rows"]==2
CHILD="""
import os,sys,signal
from uuid import UUID
from test_metadata import connect
from atlas.metadata import Catalog
from atlas.parquet_storage import Objects
from atlas.publication import Publisher
db,sb,qb,wb,jid,mode=sys.argv[1:]
with connect(db) as c:
 p=Publisher(Catalog(c,'alice'),Objects(bucket=sb),Objects(bucket=qb),Objects(bucket=wb),lease_seconds=2)
 if mode=='before':
  original=p._atomic
  def die(*a):original(*a);os.kill(os.getpid(),signal.SIGKILL)
  p._atomic=die
 elif mode=='stage':
  original=p.tx.snapshots.prepare
  def die(*a):os.kill(os.getpid(),signal.SIGKILL)
  p.tx.snapshots.prepare=die
 p.publish(UUID(jid))
 os.kill(os.getpid(),signal.SIGKILL)
"""
@pytest.mark.parametrize("mode",["stage","before","after"])
def test_process_crash(pub,mode):
    vctx,w,p=pub;c,o,g,q,v=vctx;j,t,s=ready(pub)
    child=subprocess.run([sys.executable,"-c",CHILD,c.info.dbname,o.bucket,q.bucket,w.bucket,str(j["id"]),mode],env=dict(os.environ,PYTHONPATH="/app/src:/app/tests"),capture_output=True,timeout=30)
    assert child.returncode==-signal.SIGKILL,child.stderr.decode()
    if mode!="after":
        assert_empty(pub,t);time.sleep(2.2)
    r=p.publish(j["id"]);assert r["accepted_rows"]==2 and p.cat.get_snapshot(t.id).row_count==2
    assert c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(1,)
