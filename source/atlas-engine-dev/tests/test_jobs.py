import os,sys,time,signal,subprocess,threading,concurrent.futures
from dataclasses import replace
from uuid import uuid4
import pytest,psycopg
from test_ingestion_foundation import c
from test_uploads import ctx
from test_validation import vctx,DATA
from test_readers import upload
from test_inference import table
from test_metadata import connect
from atlas.inference import Inference
from atlas.jobs import Jobs,LeaseLost,Cancelled
from atlas.metadata import Conflict,NotFound,Catalog
from atlas.validation import Validation
from atlas.uploads import UploadGateway
from atlas.parquet_storage import Objects
from botocore.exceptions import EndpointConnectionError

def submit(vctx,b=DATA,mode="quarantine",key=None,fmt="jsonl"):
    c,o,g,q,v=vctx;s=upload(g,b,fmt);e=Inference(g);p=e.propose(s.id,uuid4().hex,max_rows=1)
    t=table(g.cat,[("value","int64",False)])
    a=e.approve(p["id"],t.id,0,{"x":1},uuid4().hex,confirm=True,allow_risk=True)
    j=Jobs(c).submit("alice",a["id"],key or uuid4().hex,mode=mode,bps=0 if mode=="strict" else 10000,max_bad=0 if mode=="strict" else 100)
    return j,a,t,s
def run(vctx,j):
    c,o,g,q,v=vctx;repo=Jobs(c);claim=repo.claim("worker")
    assert claim.job_id==j["id"]
    return repo.execute(claim,o,q)

def test_submit_idempotency_owner(vctx):
    c,o,g,q,v=vctx;j,a,t,s=submit(vctx,key="same");r=Jobs(c)
    assert r.submit("alice",a["id"],"same",mode="quarantine",bps=10000,max_bad=100)==j
    with pytest.raises(Conflict):r.submit("alice",a["id"],"same")
    with pytest.raises(NotFound):r.submit("bob",a["id"],"x")
    with pytest.raises(NotFound):r.status("bob",j["id"])
    with pytest.raises(NotFound):r.cancel("bob",j["id"])
    assert c.execute("SELECT count(*) FROM ingestion.column_mappings WHERE job_id=%s",(j["id"],)).fetchone()==(1,)

def test_queue_concurrent(vctx):
    c,o,g,q,v=vctx;j,a,t,s=submit(vctx);j2,*_=submit(vctx);bar=threading.Barrier(5)
    def claim(i):
        with connect(c.info.dbname) as conn:
            bar.wait(timeout=10);return Jobs(conn).claim("worker-"+str(i))
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as ex:results=list(ex.map(claim,range(5)))
    claims=[x for x in results if x];assert len(claims)==1 and claims[0].job_id==j["id"]
    assert Jobs(c).execute(claims[0],o,q)["state"]=="VALIDATED"
    assert Jobs(c).claim("next").job_id==j2["id"]

def test_validation_only(vctx):
    c,o,g,q,v=vctx;j,a,t,s=submit(vctx);r=run(vctx,j);x=r["attempts"][0]
    assert r["state"]=="VALIDATED" and x["state"]=="VALIDATED" and (x["processed_rows"],x["valid_rows"],x["rejected_rows"],x["quarantined_rows"])==(5,2,3,3)
    assert g.cat.get_table(t.id).revision==0
    for name in ("transactions","commit_records"):assert c.execute("SELECT count(*) FROM atlas."+name).fetchone()==(0,)
    assert c.execute("SELECT count(*) FROM ingestion.receipts").fetchone()==(0,)

def test_rejected_not_retried(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx,mode="strict")
    r=run(vctx,j);assert r["state"]=="FAILED" and r["last_error"]=="VALIDATION" and len(r["attempts"])==1
    assert Jobs(c).claim("next") is None

def test_cancel_queued_and_validated(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c)
    assert r.cancel("alice",j["id"])["state"]=="CANCELLED" and r.claim("worker") is None
    k,*_=submit(vctx);assert run(vctx,k)["state"]=="VALIDATED"
    x=r.cancel("alice",k["id"]);assert x["state"]=="CANCELLED" and x["attempts"][0]["state"]=="CANCELLED"
    assert r.cancel("alice",k["id"])["state"]=="CANCELLED"

def test_cancel_active(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c);cl=r.claim("worker");entered=threading.Event();release=threading.Event()
    def work():
        with connect(c.info.dbname) as conn:
            def sink(row):entered.set();assert release.wait(10)
            return Jobs(conn).execute(cl,o,q,on_valid=sink)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        f=pool.submit(work)
        try:
            assert entered.wait(10);assert r.cancel("alice",j["id"])["cancel_requested"]
        finally:release.set()
        assert f.result()["state"]=="CANCELLED"
    assert r.claim("next") is None

def test_incremental_progress(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx,b'{"x":1}\n'*10000);r=Jobs(c);cl=r.claim("worker");entered=threading.Event();release=threading.Event()
    def work():
        with connect(c.info.dbname) as conn:
            n=0
            def sink(row):
                nonlocal n
                n+=1
                if n==5000:entered.set();assert release.wait(10)
            return Jobs(conn).execute(cl,o,q,on_valid=sink)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        f=pool.submit(work)
        try:
            assert entered.wait(10);x=r.status("alice",j["id"])["attempts"][0];assert x["processed_rows"]==4096 and x["valid_rows"]==4096 and x["bytes_read"]==0
        finally:release.set()
        x=f.result()["attempts"][0];assert x["processed_rows"]==10000 and x["bytes_read"]==80000

def test_fence_and_heartbeat(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c,lease_seconds=2);cl=r.claim("worker")
    before=c.execute("SELECT expires_at FROM ingestion.worker_leases WHERE job_id=%s",(cl.job_id,)).fetchone()[0]
    time.sleep(.15);r.heartbeat(cl)
    assert c.execute("SELECT expires_at FROM ingestion.worker_leases WHERE job_id=%s",(cl.job_id,)).fetchone()[0]>before
    for wrong in (replace(cl,fence=uuid4()),replace(cl,generation=2),replace(cl,worker="other"),replace(cl,approval_id=uuid4())):
        with pytest.raises(LeaseLost):r.checkpoint(wrong,1,0)
    with pytest.raises(Conflict):v.run(cl.job_id,cl.attempt_id,cl.approval_id)
    assert r.claim("other") is None
    time.sleep(2.1);new=r.claim("other");assert new.generation==2 and new.attempt_id!=cl.attempt_id
    with pytest.raises(LeaseLost):r.heartbeat(cl)
    with pytest.raises(LeaseLost):r.finish(cl,error="INTERNAL")
    assert r.execute(new,o,q)["state"]=="VALIDATED"

def test_retry_exhaustion(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c,lease_seconds=1)
    for i in range(4):
        cl=r.claim("worker");assert cl.generation==i+1;time.sleep(1.08)
    assert r.claim("other") is None
    x=r.status("alice",j["id"]);assert x["state"]=="FAILED" and x["last_error"]=="LEASE_EXPIRED" and len(x["attempts"])==4

def test_transient_retry(vctx,monkeypatch):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c,lease_seconds=2);cl=r.claim("worker")
    orig=Validation.run
    def transient(*a,**k):raise EndpointConnectionError(endpoint_url="http://test.invalid")
    monkeypatch.setattr(Validation,"run",transient)
    x=r.execute(cl,o,q);assert x["state"]=="QUEUED" and x["last_error"]=="TRANSIENT"
    assert r.claim("next") is None
    monkeypatch.setattr(Validation,"run",orig);time.sleep(5.1);new=r.claim("next");assert new.generation==2
    assert r.execute(new,o,q)["state"]=="VALIDATED"

def test_cancel_expired(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c,lease_seconds=1);cl=r.claim("worker")
    r.cancel("alice",j["id"]);time.sleep(1.1);assert r.claim("next") is None
    assert r.status("alice",j["id"])["state"]=="CANCELLED"

CHILD="""
import os,sys,signal
from test_metadata import connect
from atlas.jobs import Jobs
from atlas.parquet_storage import Objects
from atlas.validation import Validation
db,sb,qb,mode=sys.argv[1:]
with connect(db) as c:
 r=Jobs(c,lease_seconds=2);cl=r.claim('crasher');assert cl
 if mode=='result':
  orig=r.finish
  def die(*a,**k):os.kill(os.getpid(),signal.SIGKILL)
  r.finish=die
  r.execute(cl,Objects(bucket=sb),Objects(bucket=qb))
 else:
  def die(row):os.kill(os.getpid(),signal.SIGKILL)
  r.execute(cl,Objects(bucket=sb),Objects(bucket=qb),on_valid=die)
"""
@pytest.mark.parametrize("mode",["running","result"])
def test_process_crash(vctx,mode):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c,lease_seconds=2)
    p=subprocess.run([sys.executable,"-c",CHILD,c.info.dbname,o.bucket,q.bucket,mode],env=dict(os.environ,PYTHONPATH="/app/src:/app/tests"),capture_output=True,timeout=25)
    assert p.returncode==-signal.SIGKILL,p.stderr.decode()
    first=r.status("alice",j["id"])["attempts"][0];assert r.claim("next") is None
    time.sleep(2.15);cl=r.claim("next");assert cl.generation==2
    assert (cl.attempt_id==first["id"])==(mode=="result")
    x=r.execute(cl,o,q);assert x["state"]=="VALIDATED" and len(x["attempts"])==(1 if mode=="result" else 2)

def test_real_supervisor(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx)
    env=dict(os.environ,ATLAS_WORKER_DB=c.info.dbname,ATLAS_WORKER_SOURCE=o.bucket,ATLAS_WORKER_QUARANTINE=q.bucket)
    p=subprocess.run([sys.executable,"-m","atlas.job_worker","--deadline","30"],env=env,capture_output=True,timeout=35)
    assert p.returncode==0,p.stderr.decode()
    assert Jobs(c).status("alice",j["id"])["state"]=="VALIDATED"

def test_concurrent_submission(vctx):
    c,o,g,q,v=vctx;j,a,t,s=submit(vctx,key='original');bar=threading.Barrier(4)
    def submitter(i):
        with connect(c.info.dbname) as conn:
            bar.wait(timeout=10);return Jobs(conn).submit('alice',a['id'],'concurrent',mode='strict')['id']
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:ids=list(pool.map(submitter,range(4)))
    assert len(set(ids))==1
    assert c.execute("SELECT count(*) FROM ingestion.jobs WHERE idempotency_key='concurrent'").fetchone()==(1,)

def test_cancel_after_durable_result(vctx,monkeypatch):
    c,o,g,q,v=vctx;j,*_=submit(vctx);r=Jobs(c);cl=r.claim('worker');finish=r.finish
    def cancel_first(claim,result=None,error=None):
        assert result and result['outcome']=='ACCEPTED';r.cancel('alice',j['id']);return finish(claim,result,error)
    monkeypatch.setattr(r,'finish',cancel_first)
    assert r.execute(cl,o,q)['state']=='CANCELLED'

def test_stale_target(vctx):
    from atlas.schema import SchemaEngine
    c,o,g,q,v=vctx;j,a,t,s=submit(vctx);w=Objects(bucket='atlas-storage-test-'+uuid4().hex[:12]);w.ensure()
    try:
        SchemaEngine(g.cat,w).evolve(t.id,[{'op':'rename','name':'value','new_name':'renamed'}],'rename')
        with pytest.raises(Conflict):Jobs(c).submit('alice',a['id'],'stale')
        assert Jobs(c).claim('worker') is None
        assert Jobs(c).status('alice',j['id'])['state']=='CONFLICTED'
    finally:
        for page in w.client.get_paginator('list_objects_v2').paginate(Bucket=w.bucket):
            for x in page.get('Contents',[]):w.client.delete_object(Bucket=w.bucket,Key=x['Key'])
        w.client.delete_bucket(Bucket=w.bucket)

def test_supervisor_loop(vctx):
    c,o,g,q,v=vctx;j,*_=submit(vctx);k,*_=submit(vctx)
    env=dict(os.environ,ATLAS_WORKER_DB=c.info.dbname,ATLAS_WORKER_SOURCE=o.bucket,ATLAS_WORKER_QUARANTINE=q.bucket)
    p=subprocess.run([sys.executable,'-m','atlas.job_worker','--loop','--max-jobs','2'],env=env,capture_output=True,timeout=35)
    assert p.returncode==0,p.stderr.decode()
    assert all(Jobs(c).status('alice',x['id'])['state']=='VALIDATED' for x in (j,k))
