import io,json,threading,concurrent.futures
from uuid import uuid4
from datetime import date,datetime,timezone
import pytest,psycopg,pyarrow as pa,pyarrow.parquet as pq
from test_uploads import ctx
from test_ingestion_foundation import c
from test_metadata import connect
from test_readers import upload
from atlas.inference import Inference,sample,classify
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.models import FieldSpec,LogicalType
from atlas.uploads import UploadGateway
from atlas.schema import SchemaEngine
from atlas.parquet_storage import IntegrityError
def table(cat,fields):
    d=cat.create_dataset("Dataset "+uuid4().hex[:8])
    return cat.create_table(d.id,"Target",[FieldSpec(n,LogicalType(t),null) for n,t,null in fields])
@pytest.mark.parametrize("value,kind,warn",[
 ("001","utf8","leading_zero"),("9223372036854775807","int64","wide_integer"),("-9223372036854775808","int64","wide_integer"),
 ("9223372036854775808","utf8","int64_overflow"),("true","boolean","text_coercion"),("2024-02-29","date","text_coercion"),
 ("2023-02-29","utf8","invalid_date"),("2026-01-01T00:00:00Z","timestamp_utc","text_coercion"),
 ("2026-01-01T00:00:00+05:00","utf8",None),("1.25","double","decimal_precision"),("1e999","utf8","nonfinite"),
 ("","utf8","empty_string"),(" 1","utf8",None),("01.5","utf8",None)])
def test_csv_lexical(value,kind,warn):assert classify(value,True)==(kind,warn)
def test_native_types():
    assert classify("123",False)==("utf8",None)
    assert classify(2**63-1,False)==("int64","wide_integer")
    assert classify(True,False)==("boolean",None)
    assert classify(date(2026,1,1),False)==("date",None)
    assert classify(datetime(2026,1,1,tzinfo=timezone.utc),False)==("timestamp_utc",None)
def test_sample_conflicts():
    f,n,b,tr=sample(iter([{"x":2**63-1,"y":None,"z":1},{"x":1.5,"z":2.0}]),"jsonl")
    d={x["name"]:x for x in f}
    assert n==2 and not tr and d["x"]["type"]=="utf8" and "mixed_types" in d["x"]["warnings"]
    assert d["y"]["nullable"] and d["y"]["missing"]==1 and "all_null" in d["y"]["warnings"]
    assert d["z"]["type"]=="double"
def test_bounds():
    f,n,b,tr=sample(({"a":i} for i in range(100000)),"jsonl",max_rows=100)
    assert n==100 and tr
    f,n,b,tr=sample(({"a":"x"*100} for _ in range(100)),"csv",max_bytes=1000)
    assert n==9 and b<=1000 and tr
    with pytest.raises(ValueError):sample(iter([]),"csv")
    with pytest.raises(ValueError):sample(iter([{"a":"x"*100}]),"csv",max_bytes=1)
    with pytest.raises(ValueError):sample(({str(i):1} for i in range(33)),"jsonl")
def test_csv_proposal(ctx):
    c,o,g=ctx;s=upload(g,b"id,amount,day,at,paid\n001,1.25,2024-02-29,2026-01-01T00:00:00Z,true\n002,2.5,2024-03-01,2026-01-01T00:00:01Z,false","csv")
    e=Inference(g);p=e.propose(s.id,"preview");d={f["name"]:f for f in p["fields"]}
    assert [d[x]["type"] for x in ("id","amount","day","at","paid")]==["utf8","double","date","timestamp_utc","boolean"]
    assert e.get(p["id"])==e.propose(s.id,"preview")==p
    with pytest.raises(Conflict):e.propose(s.id,"preview",max_rows=1)
    with pytest.raises(psycopg.Error):c.execute("UPDATE ingestion.schema_proposals SET sampled_rows=0 WHERE id=%s",(p["id"],))
def test_parquet_proposal(ctx,tmp_path):
    c,o,g=ctx;p=tmp_path/"p";pq.write_table(pa.table({"id":[2**63-1,None],"day":[date(2024,2,29),None],"at":pa.array([datetime(2024,2,29,tzinfo=timezone.utc),None],type=pa.timestamp("us",tz="UTC"))}),p)
    s=upload(g,p.read_bytes(),"parquet");r=Inference(g).propose(s.id,"preview")
    assert [(x["type"],x["nullable"]) for x in r["fields"]]==[("int64",True),("date",True),("timestamp_utc",True)]
def test_approval(ctx):
    c,o,g=ctx;s=upload(g,b'{"n":1,"city":"North"}\n{"n":2,"city":"East"}',"jsonl");e=Inference(g);p=e.propose(s.id,"p")
    t=table(g.cat,[("number","int64",False),("region","utf8",False),("extra","utf8",True)])
    mapping={"n":1,"city":2}
    with pytest.raises(ValueError):e.approve(p["id"],t.id,0,mapping,"a")
    a=e.approve(p["id"],t.id,0,mapping,"a",confirm=True)
    assert a==e.approve(p["id"],t.id,0,mapping,"a",confirm=True)==e.require_current(a["id"])
    assert [(x["source"],x["field_id"]) for x in a["mapping"]]==[("city",2),("n",1)]
    assert g.cat.get_table(t.id).revision==0
    with pytest.raises(Conflict):e.approve(p["id"],t.id,0,{"n":2,"city":1},"a",confirm=True)
    with pytest.raises(psycopg.Error):c.execute("UPDATE ingestion.schema_approvals SET base_revision=1 WHERE id=%s",(a["id"],))
def test_incompatible_and_null(ctx):
    c,o,g=ctx;s=upload(g,b'{"id":9223372036854775807,"x":null}',"jsonl");e=Inference(g);p=e.propose(s.id,"p")
    for fields,m in [([("id","double",False),("x","utf8",True)],{"id":1,"x":2}),([("id","int64",False),("x","utf8",False)],{"id":1,"x":2}),([("id","int64",False),("x","utf8",True),("missing","int64",False)],{"id":1,"x":2}),([("id","int64",False)],{"id":1})]:
        t=table(g.cat,fields)
        with pytest.raises(ValueError):e.approve(p["id"],t.id,0,m,uuid4().hex,confirm=True,allow_risk=True)
def test_explicit_identifier(ctx):
    c,o,g=ctx;s=upload(g,b"id\n12\n13","csv");e=Inference(g);p=e.propose(s.id,"p");t=table(g.cat,[("id","int64",False)])
    with pytest.raises(ValueError):e.approve(p["id"],t.id,0,{"id":1},"a",confirm=True)
    a=e.approve(p["id"],t.id,0,{"id":1},"a",confirm=True,allow_risk=True)
    assert "explicit_identifier_conversion" in a["mapping"][0]["warnings"]
    s2=upload(g,b"id\n001","csv");p2=e.propose(s2.id,"p2")
    with pytest.raises(ValueError):e.approve(p2["id"],t.id,0,{"id":1},"a2",confirm=True,allow_risk=True)
def test_stale_and_owner(ctx):
    c,o,g=ctx;s=upload(g,b'{"x":1}',"jsonl");e=Inference(g);p=e.propose(s.id,"p");t=table(g.cat,[("x","int64",False)])
    a=e.approve(p["id"],t.id,0,{"x":1},"a",confirm=True)
    # Schema evolution uses warehouse objects, so use isolated test warehouse via fixture.
    other=Inference(UploadGateway(Catalog(c,"bob"),o))
    for fn,arg in [(other.get,p["id"]),(other.get_approval,a["id"]),(lambda x:other.propose(x,"p"),s.id)]:
        with pytest.raises(NotFound):fn(arg)
    with pytest.raises(NotFound):other.approve(p["id"],t.id,0,{"x":1},"a",confirm=True)
    with pytest.raises(Conflict):e.approve(p["id"],t.id,1,{"x":1},"stale",confirm=True)
def test_concurrent_approval(ctx):
    c,o,g=ctx;s=upload(g,b'{"x":1}',"jsonl");e=Inference(g);p=e.propose(s.id,"p");t=table(g.cat,[("x","int64",False)]);bar=threading.Barrier(2)
    def run(i):
        with connect(c.info.dbname) as conn:
            z=Inference(UploadGateway(Catalog(conn,"alice"),o));bar.wait(timeout=10)
            return z.approve(p["id"],t.id,0,{"x":1},"same",confirm=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:r=list(pool.map(run,range(2)))
    assert r[0]==r[1] and c.execute("SELECT count(*) FROM ingestion.schema_approvals").fetchone()==(1,)
def test_partial_preview_verifies_full(ctx):
    c,o,g=ctx;s=upload(g,b"a\n"+b"1\n"*4500000,"csv");chunks=g.status(s.upload_id)["chunks"]
    o.client.put_object(Bucket=o.bucket,Key=chunks[-1].path,Body=b"x"*chunks[-1].bytes)
    with pytest.raises(IntegrityError):Inference(g).propose(s.id,"p",max_rows=1)
    assert c.execute("SELECT count(*) FROM ingestion.schema_proposals").fetchone()==(0,)
def test_partial_preview_not_full_validation(ctx):
    c,o,g=ctx;s=upload(g,b'a\n1\n2\n"bad',"csv");r=Inference(g).propose(s.id,"p",max_rows=1)
    assert r["sampled_rows"]==1 and r["options"]["truncated"]

def test_actual_schema_change_invalidates_approval(ctx):
    from atlas.parquet_storage import Objects
    c,o,g=ctx;s=upload(g,b'{"x":1}',"jsonl");e=Inference(g);p=e.propose(s.id,"p");t=table(g.cat,[("x","int64",False)])
    a=e.approve(p["id"],t.id,0,{"x":1},"a",confirm=True)
    w=Objects(bucket="atlas-storage-test-"+uuid4().hex[:12]);w.ensure()
    try:
        SchemaEngine(g.cat,w).evolve(t.id,[{"op":"rename","name":"x","new_name":"renamed"}],"rename")
        assert g.cat.columns(t.id)[0].field_id==1
        with pytest.raises(Conflict):e.require_current(a["id"])
        with pytest.raises(Conflict):e.approve(p["id"],t.id,0,{"x":1},"new",confirm=True)
        b=e.approve(p["id"],t.id,1,{"x":1},"new",confirm=True)
        assert b["schema_id"]!=a["schema_id"] and b["mapping"][0]["field_id"]==1
    finally:
        for page in w.client.get_paginator("list_objects_v2").paginate(Bucket=w.bucket):
            for x in page.get("Contents",[]):w.client.delete_object(Bucket=w.bucket,Key=x["Key"])
        w.client.delete_bucket(Bucket=w.bucket)

def test_concurrent_preview(ctx,monkeypatch):
    import atlas.inference as module
    c,o,g=ctx;s=upload(g,b'{"x":1}',"jsonl");bar=threading.Barrier(2);original=module.sample
    def run(i):
        with connect(c.info.dbname) as conn:
            z=Inference(UploadGateway(Catalog(conn,"alice"),o))
            # Synchronize after sampling and releasing the source advisory lock.
            orig=z.g.iter_source
            def source(*args):
                yield from orig(*args)
                bar.wait(timeout=10)
            z.g.iter_source=source
            for _ in range(30):
                try:return z.propose(s.id,"same")
                except Conflict as exc:
                    if "busy" not in str(exc):raise
                    import time;time.sleep(.05)
            raise AssertionError("preview never recovered")
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:r=list(pool.map(run,range(2)))
    assert r[0]==r[1] and c.execute("SELECT count(*) FROM ingestion.schema_proposals").fetchone()==(1,)
