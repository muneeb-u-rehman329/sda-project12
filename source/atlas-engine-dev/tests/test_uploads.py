import hashlib,io,os,signal,subprocess,sys,threading,concurrent.futures
from uuid import uuid4
import pytest
from test_ingestion_foundation import c
from test_metadata import connect
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.ingestion import ingestion_buckets,CHUNK_BYTES
from atlas.parquet_storage import Objects,IntegrityError
from atlas.uploads import UploadGateway
def sha(b):return hashlib.sha256(b).hexdigest()
@pytest.fixture
def ctx(c):
    o,_=ingestion_buckets(uuid4().hex[:12]);o.ensure()
    try:yield c,o,UploadGateway(Catalog(c,"alice"),o)
    finally:
        for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=o.bucket):
            for x in page.get("Contents",[]):o.client.delete_object(Bucket=o.bucket,Key=x["Key"])
        o.client.delete_bucket(Bucket=o.bucket)
def reserve(g,b,key="key",digest=None):return g.reserve("file.csv","csv",len(b),digest or sha(b),key)
def put(g,u,b,n=0):return g.put_chunk(u.id,n,io.BytesIO(b),len(b),sha(b))
def test_resume_out_of_order(ctx):
    c,o,g=ctx;a=b"x"*CHUNK_BYTES;b=b"end";u=reserve(g,a+b)
    put(g,u,b,1);assert g.status(u.id)["missing"]==[0]
    with connect(c.info.dbname) as other:
        h=UploadGateway(Catalog(other,"alice"),o);assert h.recover(u.id)["registered_bytes"]==3
        put(h,u,a);s=h.finalize(u.id)
        assert s==h.finalize(u.id) and b"".join(h.iter_source(s.id))==a+b
    assert g.status(u.id)["missing"]==[] and g.status(u.id)["upload"].state=="FINALIZED"
    assert c.execute("SELECT count(*) FROM ingestion.sources").fetchone()==(1,)
def test_replay(ctx):
    c,o,g=ctx;u=reserve(g,b"abc");x=put(g,u,b"abc");assert x==put(g,u,b"abc")
    with pytest.raises(Conflict):put(g,u,b"xyz")
    s=g.finalize(u.id);assert put(g,u,b"abc")==x and g.finalize(u.id)==s
    assert o.client.list_objects_v2(Bucket=o.bucket)["KeyCount"]==1
@pytest.mark.parametrize("payload,digest",[ (b"ab",sha(b"abc")),(b"abcd",sha(b"abc")),(b"xyz",sha(b"abc")) ])
def test_invalid_bytes(ctx,payload,digest):
    c,o,g=ctx;u=reserve(g,b"abc")
    with pytest.raises(IntegrityError):g.put_chunk(u.id,0,io.BytesIO(payload),3,digest)
    assert g.status(u.id)["missing"]==[0] and not o.client.list_objects_v2(Bucket=o.bucket).get("Contents")
@pytest.mark.parametrize("n,size",[(1,3),(-1,3),(True,3),(0,4),(0,True)])
def test_invalid_descriptor(ctx,n,size):
    c,o,g=ctx;u=reserve(g,b"abc")
    with pytest.raises(ValueError):g.put_chunk(u.id,n,io.BytesIO(b"abc"),size,sha(b"abc"))
def test_missing(ctx):
    c,o,g=ctx;u=reserve(g,b"abc")
    with pytest.raises(Conflict,match="Missing"):g.finalize(u.id)
    assert g.status(u.id)["source"] is None
def test_wrong_complete_digest(ctx):
    c,o,g=ctx;u=reserve(g,b"abc",digest=sha(b"xyz"));put(g,u,b"abc")
    with pytest.raises(IntegrityError,match="Complete"):g.finalize(u.id)
    assert g.status(u.id)["upload"].state=="UPLOADING"
@pytest.mark.parametrize("mode",["missing","same_length","different_length"])
def test_corruption(ctx,mode):
    c,o,g=ctx;u=reserve(g,b"abc");x=put(g,u,b"abc")
    if mode=="missing":o.client.delete_object(Bucket=o.bucket,Key=x.path)
    else:o.client.put_object(Bucket=o.bucket,Key=x.path,Body=b"xyz" if mode=="same_length" else b"x")
    for f in (g.finalize,g.recover):
        with pytest.raises(IntegrityError):f(u.id)
    assert g.status(u.id)["source"] is None
def test_post_finalize_corruption(ctx):
    c,o,g=ctx;u=reserve(g,b"abc");x=put(g,u,b"abc");s=g.finalize(u.id)
    o.client.put_object(Bucket=o.bucket,Key=x.path,Body=b"xyz")
    with pytest.raises(IntegrityError):next(g.iter_source(s.id))
    with pytest.raises(IntegrityError):g.finalize(u.id)
def test_owner(ctx):
    c,o,g=ctx;u=reserve(g,b"abc");put(g,u,b"abc");s=g.finalize(u.id);h=UploadGateway(Catalog(c,"bob"),o)
    for f in (h.status,h.finalize,h.recover,h.abort):
        with pytest.raises(NotFound):f(u.id)
    with pytest.raises(NotFound):put(h,u,b"abc")
    with pytest.raises(NotFound):next(h.iter_source(s.id))
def test_bucket_boundary(ctx):
    c,o,g=ctx
    for name in ("atlas-warehouse","atlas-ingestion-quarantine","atlas-ingestion-source"):
        with pytest.raises(ValueError):UploadGateway(Catalog(c,"alice"),Objects(bucket=name))
def test_abort(ctx):
    c,o,g=ctx;u=reserve(g,b"abc");put(g,u,b"abc")
    assert g.abort(u.id).state=="ABORTED" and g.abort(u.id).state=="ABORTED"
    with pytest.raises(Conflict):g.finalize(u.id)
    with pytest.raises(Conflict):put(g,u,b"abc")
    assert g.recover(u.id)["source"] is None
def test_expiry(ctx):
    c,o,g=ctx;id=uuid4()
    c.execute("INSERT INTO ingestion.upload_sessions(id,owner_subject,idempotency_key,request_hash,filename,format,expected_bytes,expected_sha256,created_at,expires_at) VALUES (%s,'alice','expired',%s,'x.csv','csv',3,%s,now()-interval '2 hours',now()-interval '1 hour')",(id,sha(b"abc"),sha(b"abc")))
    with pytest.raises(Conflict,match="expired"):g.finalize(id)
    assert g.status(id)["upload"].state=="EXPIRED"
def test_concurrent_retry(ctx):
    c,o,g=ctx;u=reserve(g,b"abc");entered=threading.Event();release=threading.Event()
    class Block(io.BytesIO):
        def read(self,n):
            entered.set();assert release.wait(10);return super().read(n)
    def writer():
        with connect(c.info.dbname) as other:return UploadGateway(Catalog(other,"alice"),o).put_chunk(u.id,0,Block(b"abc"),3,sha(b"abc"))
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        f=pool.submit(writer)
        try:
            assert entered.wait(10)
            with pytest.raises(Conflict,match="busy"):put(g,u,b"abc")
            with pytest.raises(Conflict,match="busy"):g.finalize(u.id)
        finally:release.set()
        x=f.result()
    assert put(g,u,b"abc")==x
def test_concurrent_finalize(ctx,monkeypatch):
    c,o,g=ctx;u=reserve(g,b"abc");put(g,u,b"abc");entered=threading.Event();release=threading.Event()
    def worker():
        with connect(c.info.dbname) as other:
            h=UploadGateway(Catalog(other,"alice"),o);orig=h._verify_all
            def wait(*a):
                orig(*a);entered.set();assert release.wait(10)
            h._verify_all=wait;return h.finalize(u.id)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        f=pool.submit(worker)
        try:
            assert entered.wait(10)
            with pytest.raises(Conflict,match="busy"):g.finalize(u.id)
            with pytest.raises(Conflict,match="busy"):g.abort(u.id)
        finally:release.set()
        s=f.result()
    assert g.finalize(u.id)==s
def test_rollback_finalization(ctx):
    c,o,g=ctx;u=reserve(g,b"abc");put(g,u,b"abc")
    c.execute("CREATE FUNCTION ingestion.fail_source() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'failure'; END $$")
    c.execute("CREATE TRIGGER fail_source BEFORE INSERT ON ingestion.sources FOR EACH ROW EXECUTE FUNCTION ingestion.fail_source()")
    import psycopg
    with pytest.raises(psycopg.Error):g.finalize(u.id)
    assert g.status(u.id)["upload"].state=="UPLOADING" and g.status(u.id)["source"] is None
    c.execute("DROP TRIGGER fail_source ON ingestion.sources");assert g.finalize(u.id)
CHILD="""
import os,sys,signal,io,hashlib
from uuid import UUID
from test_metadata import connect
from atlas.metadata import Catalog
from atlas.parquet_storage import Objects
from atlas.uploads import UploadGateway
db,bucket,id,mode=sys.argv[1:]
with connect(db) as c:
 o=Objects(bucket=bucket);g=UploadGateway(Catalog(c,'alice'),o)
 if mode=='put':
  orig=o.put_once
  def crash(*a):
   orig(*a);os.kill(os.getpid(),signal.SIGKILL)
  o.put_once=crash;g.put_chunk(UUID(id),0,io.BytesIO(b'abc'),3,hashlib.sha256(b'abc').hexdigest())
 else:g.finalize(UUID(id))
 os.kill(os.getpid(),signal.SIGKILL)
"""
@pytest.mark.parametrize("mode",["put","finalize"])
def test_process_crash(ctx,mode):
    c,o,g=ctx;u=reserve(g,b"abc")
    if mode=="finalize":put(g,u,b"abc")
    env=dict(os.environ,PYTHONPATH="/app/src:/app/tests")
    p=subprocess.run([sys.executable,"-c",CHILD,c.info.dbname,o.bucket,str(u.id),mode],env=env,capture_output=True,timeout=25)
    assert p.returncode==-signal.SIGKILL,p.stderr.decode()
    if mode=="put":
        assert g.recover(u.id)["missing"]==[0]
        put(g,u,b"abc");assert o.client.list_objects_v2(Bucket=o.bucket)["KeyCount"]==1
    else:assert g.recover(u.id)["upload"].state=="FINALIZED"
    s=g.finalize(u.id);assert b"".join(g.iter_source(s.id))==b"abc"
def test_orphan_mismatch(ctx,tmp_path):
    c,o,g=ctx;u=reserve(g,b"abc");p=tmp_path/"bad";p.write_bytes(b"xyz");o.put_once(f"uploads/{u.id}/chunks/0",p)
    with pytest.raises(IntegrityError):put(g,u,b"abc")
    assert g.status(u.id)["missing"]==[0]
def test_bounded_reader(ctx):
    c,o,g=ctx;b=b"x"*CHUNK_BYTES;u=reserve(g,b)
    class Bounded(io.BytesIO):
        def read(self,n):
            assert 0<n<=1024*1024
            return super().read(n)
    g.put_chunk(u.id,0,Bounded(b),len(b),sha(b));s=g.finalize(u.id)
    assert sum(len(x) for x in g.iter_source(s.id))==len(b)
