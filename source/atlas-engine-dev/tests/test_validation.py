import io,os,sys,signal,subprocess,threading,concurrent.futures
from uuid import uuid4
from datetime import date,datetime,timezone
from decimal import Decimal
import pytest,psycopg
from test_ingestion_foundation import c,job,attempt
from test_uploads import ctx
from test_readers import upload
from test_inference import table
from test_metadata import connect
from atlas.inference import Inference
from atlas.ingestion import ingestion_buckets
from atlas.validation import Validation,convert,RowError
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.uploads import UploadGateway
from atlas.parquet_storage import Objects,IntegrityError
@pytest.fixture
def vctx(ctx):
    c,o,g=ctx;_,q=ingestion_buckets(uuid4().hex[:12]);q.ensure()
    try:yield c,o,g,q,Validation(g,q)
    finally:
        for page in q.client.get_paginator("list_objects_v2").paginate(Bucket=q.bucket):
            for x in page.get("Contents",[]):q.client.delete_object(Bucket=q.bucket,Key=x["Key"])
        q.client.delete_bucket(Bucket=q.bucket)
def setup(vctx,b,fmt="jsonl",mode="quarantine",bps=10000,max_bad=100,budget=67108864,fields=None):
    c,o,g,q,v=vctx;s=upload(g,b,fmt);e=Inference(g);p=e.propose(s.id,uuid4().hex,max_rows=1)
    t=table(g.cat,fields or [("value","int64",False)])
    a=e.approve(p["id"],t.id,0,{f["name"]:i+1 for i,f in enumerate(p["fields"])},uuid4().hex,confirm=True,allow_risk=True)
    policy=uuid4();c.execute("INSERT INTO ingestion.validation_policies VALUES (%s,'alice',%s,%s,%s)",(policy,mode,bps,max_bad))
    j=job(c,(g.cat,t,s.id,p["id"],policy),key=uuid4().hex,budget=budget);aid=attempt(c,j)
    return j,aid,a["id"],t,s
DATA=b'{"x":1}\n{"x":"secret"}\n{"x":2}\n{"extra":3}\n{"x":null}'
def test_quarantine(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);out=[]
    r=v.run(j,a,p,on_valid=out.append)
    assert r["outcome"]=="ACCEPTED" and r["complete"] and (r["valid_rows"],r["rejected_rows"])==(2,3)
    assert out==[{"value":1},{"value":2}]
    assert v.errors(j,a)==[{"row":2,"code":"TYPE","field_id":1},{"row":4,"code":"UNEXPECTED_FIELD","field_id":None},{"row":5,"code":"REQUIRED","field_id":1}]
    assert v.errors(j,a,offset=1,limit=1)[0]["row"]==4
    assert v.run(j,a,p)==r
    with pytest.raises(Conflict):v.run(j,a,p,on_valid=out.append)
    assert g.cat.get_table(t.id).revision==0 and c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(0,)
    assert c.execute("SELECT count(*) FROM ingestion.receipts").fetchone()==(0,)
    for f in v._files(j,a):assert b"secret" not in v._verify(f["path"],f["bytes"],f["sha256"])
@pytest.mark.parametrize("mode,bps,max_bad,code,complete,valid,bad",[
 ("strict",0,0,"STRICT",False,1,1),("threshold",6000,100,"NONE",True,2,3),("threshold",5999,100,"THRESHOLD",True,2,3),("quarantine",10000,1,"REJECT_LIMIT",False,2,2)])
def test_policies(vctx,mode,bps,max_bad,code,complete,valid,bad):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA,mode=mode,bps=bps,max_bad=max_bad);r=v.run(j,a,p)
    assert (r["error_code"],r["complete"],r["valid_rows"],r["rejected_rows"])==(code,complete,valid,bad)
    assert r["outcome"]==("ACCEPTED" if code=="NONE" else "REJECTED")
def test_quota(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA,budget=1);r=v.run(j,a,p)
    assert r["outcome"]=="FAILED" and r["error_code"]=="QUOTA" and not r["complete"]
    assert r["quarantined_rows"]==0 and r["rejected_rows"]==3
    assert not q.client.list_objects_v2(Bucket=q.bucket).get("Contents")
def test_malformed(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'x\n1\n2\n"bad',fmt="csv")
    r=v.run(j,a,p);assert r["outcome"]=="FAILED" and r["error_code"]=="STRUCTURE" and not r["complete"]
def test_corruption(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);x=g.status(s.upload_id)["chunks"][0];o.client.put_object(Bucket=o.bucket,Key=x.path,Body=b"x"*x.bytes)
    assert v.run(j,a,p)["error_code"]=="INTEGRITY"
def test_error_read_corruption(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);v.run(j,a,p);f=v._files(j,a)[0]
    q.client.put_object(Bucket=q.bucket,Key=f["path"],Body=b"x"*f["bytes"])
    with pytest.raises(IntegrityError):v.errors(j,a)
    with pytest.raises(IntegrityError):v.run(j,a,p)
def test_owner(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);v.run(j,a,p);other=Validation(UploadGateway(Catalog(c,"bob"),o),q)
    for f,args in [(other.result,(j,a)),(other.errors,(j,a)),(other.run,(j,a,p))]:
        with pytest.raises(NotFound):f(*args)
    with pytest.raises(ValueError):Validation(g,o)
    with pytest.raises(ValueError):v.errors(j,a,limit=1001)
def test_wrong_approval(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);j2,a2,p2,t2,s2=setup(vctx,DATA)
    with pytest.raises(Conflict):v.run(j,a,p2)
def test_precision(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'{"x":0.1}\n{"x":0.100000000000000001}\n{"x":9007199254740993}\n{"x":1e-999}\n{"x":-0.0}',fields=[("value","double",False)])
    out=[];r=v.run(j,a,p,on_valid=out.append);assert (r["valid_rows"],r["rejected_rows"])==(2,3)
    assert [e["code"] for e in v.errors(j,a)]==["PRECISION"]*3
    assert out[0]=={"value":.1}
def test_exact_integer(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'{"x":9223372036854775807}\n{"x":-9223372036854775808}\n{"x":true}')
    out=[];r=v.run(j,a,p,on_valid=out.append);assert out==[{"value":2**63-1},{"value":-2**63}] and r["rejected_rows"]==1
def test_csv_types(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'x,y,z,w,u\n1,0.1,true,2024-02-29,2024-02-29T00:00:00Z\n001,0.2,false,2024-02-30,2024-02-29T00:00:00Z',fmt="csv",fields=[("i","int64",False),("d","double",False),("b","boolean",False),("day","date",False),("at","timestamp_utc",False)])
    out=[];r=v.run(j,a,p,on_valid=out.append);assert r["valid_rows"]==1 and r["rejected_rows"]==1
    assert out==[{"i":1,"d":.1,"b":True,"day":date(2024,2,29),"at":datetime(2024,2,29,tzinfo=timezone.utc)}]
def test_nullable(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'{"x":1,"y":"a"}\n{"x":2}',fields=[("value","int64",False),("note","utf8",True),("extra","utf8",True)])
    out=[];r=v.run(j,a,p,on_valid=out.append);assert r["valid_rows"]==2 and out[1]=={"value":2,"note":None,"extra":None}
def test_concurrent(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);entered=threading.Event();release=threading.Event()
    def run():
        with connect(c.info.dbname) as conn:
            other=Validation(UploadGateway(Catalog(conn,"alice"),o),q)
            def sink(row):entered.set();assert release.wait(10)
            return other.run(j,a,p,on_valid=sink)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        f=pool.submit(run)
        try:
            assert entered.wait(10)
            with pytest.raises(Conflict,match="busy"):v.run(j,a,p)
        finally:release.set()
        r=f.result()
    assert v.run(j,a,p)==r
CHILD="""
import os,sys,signal
from uuid import UUID
from test_metadata import connect
from atlas.metadata import Catalog
from atlas.uploads import UploadGateway
from atlas.parquet_storage import Objects
from atlas.validation import Validation
db,sb,qb,j,a,p,mode=sys.argv[1:]
with connect(db) as c:
 q=Objects(bucket=qb);v=Validation(UploadGateway(Catalog(c,'alice'),Objects(bucket=sb)),q)
 if mode=='object':
  orig=q.put_once
  def die(*args):
   orig(*args);os.kill(os.getpid(),signal.SIGKILL)
  q.put_once=die
 v.run(UUID(j),UUID(a),UUID(p))
 os.kill(os.getpid(),signal.SIGKILL)
"""
@pytest.mark.parametrize("mode",["object","result"])
def test_crash(vctx,mode):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA)
    child=subprocess.run([sys.executable,"-c",CHILD,c.info.dbname,o.bucket,q.bucket,str(j),str(a),str(p),mode],env=dict(os.environ,PYTHONPATH="/app/src:/app/tests"),capture_output=True,timeout=25)
    assert child.returncode==-signal.SIGKILL,child.stderr.decode()
    if mode=="object":assert v.result(j,a) is None and len(v._files(j,a))==0
    r=v.run(j,a,p);assert r["outcome"]=="ACCEPTED" and r["rejected_rows"]==3
    assert len(v._files(j,a))==q.client.list_objects_v2(Bucket=q.bucket)["KeyCount"]==1
def test_result_immutable(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,DATA);v.run(j,a,p)
    with pytest.raises(psycopg.Error):c.execute("UPDATE ingestion.validation_results SET valid_rows=0 WHERE attempt_id=%s",(a,))

def test_no_valid_rows(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'{"x":0.100000000000000001}\n{"x":1e-999}',fields=[("value","double",False)])
    r=v.run(j,a,p);assert r["complete"] and r["error_code"]=="NO_VALID_ROWS" and r["valid_rows"]==0 and r["quarantined_rows"]==2

def test_partial_accounting(vctx):
    c,o,g,q,v=vctx;j,a,p,t,s=setup(vctx,b'{"x":1}\n{"x":"bad"}\n{"x":2}\n{broken')
    r=v.run(j,a,p);assert r["error_code"]=="STRUCTURE" and r["processed_rows"]==3 and r["rejected_rows"]==1 and r["quarantined_rows"]==0
