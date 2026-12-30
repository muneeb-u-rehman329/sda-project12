import io,os,hashlib,uuid
from pathlib import Path
from datetime import date,datetime,timezone,timedelta
import pytest
import psycopg
from psycopg import sql
import pyarrow.parquet as pq
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.models import FieldSpec,LogicalType
from atlas.migrate import migrate
from atlas.parquet_storage import Objects,ParquetStager,IntegrityError,InvalidRow

def connect(name):
    return psycopg.connect(host=os.environ["ATLAS_DB_HOST"],dbname=name,user="atlas_dev",password=os.environ["ATLAS_DB_PASSWORD"],autocommit=True,connect_timeout=5)

@pytest.fixture(scope="module")
def env():
    name="atlas_test_"+uuid.uuid4().hex
    bucket="atlas-storage-test-"+uuid.uuid4().hex[:12]
    with connect("atlas_dev") as c:c.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    o=Objects(bucket=bucket);o.ensure()
    try:
        with connect(name) as c:migrate(c)
        yield name,o
    finally:
        for item in o.client.list_objects_v2(Bucket=bucket).get("Contents",[]):o.client.delete_object(Bucket=bucket,Key=item["Key"])
        o.client.delete_bucket(Bucket=bucket)
        with connect("atlas_dev") as c:c.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))

@pytest.fixture
def ctx(env):
    name,o=env
    with connect(name) as c:
        cat=Catalog(c,"owner-"+uuid.uuid4().hex);ds=cat.create_dataset("Test")
        t=cat.create_table(ds.id,"Rows",[FieldSpec("id",LogicalType.INT64,False),FieldSpec("region",LogicalType.UTF8),FieldSpec("amount",LogicalType.DOUBLE)])
        tx=cat.begin(t.id,"append","upload",{})
        yield c,cat,t,tx,o

def rows(n):
    return ({"id":i,"region":"North" if i%2 else None,"amount":i/2} for i in range(n))

def test_staging_roundtrip(ctx,tmp_path):
    c,cat,t,tx,o=ctx;r=ParquetStager(cat,o).stage(tx.id,rows(10000),batch_rows=1024,file_rows=3000)
    assert r.rows==10000 and len(r.files)==4
    assert cat.get_transaction(tx.id).state=="STAGED"
    assert cat.get_table(t.id).revision==0 and cat.get_snapshot(t.id).row_count==0
    assert c.execute("SELECT state,row_count,file_count FROM atlas.storage_batches WHERE transaction_id=%s",(tx.id,)).fetchone()==("READY",10000,4)
    assert c.execute("SELECT count(*) FROM atlas.staged_files WHERE transaction_id=%s",(tx.id,)).fetchone()==(4,)
    ids=[]
    for f in r.files:
        path=tmp_path/"read.parquet";o.download_verified(f,path)
        p=pq.ParquetFile(path)
        assert p.schema_arrow.names==["f_1","f_2","f_3"]
        assert p.metadata.row_group(0).column(0).compression=="ZSTD"
        assert "field_id=1" in str(p.schema)
        ids.extend(p.read(columns=["f_1"]).column(0).to_pylist())
    assert ids==list(range(10000))
    assert r.files[0].stats["f_1"]=={"min":0,"max":2999,"null_count":0}
    assert sum(f.stats["f_2"]["null_count"] for f in r.files)==5000

@pytest.mark.parametrize("bad",[
 {"id":None,"region":"x","amount":1.0},
 {"id":True,"region":"x","amount":1.0},
 {"id":2**63,"region":"x","amount":1.0},
 {"id":1,"region":7,"amount":1.0},
 {"id":1,"region":"x","amount":float("nan")},
 {"id":1,"region":"x","amount":float("inf")},
 {"id":1,"region":"x"*4097,"amount":1.0},
 {"id":1,"region":"x"},
 {"id":1,"region":"x","amount":1.0,"extra":1},
])
def test_invalid_rows(ctx,bad):
    c,cat,t,tx,o=ctx
    with pytest.raises(InvalidRow):ParquetStager(cat,o).stage(tx.id,[bad])
    assert cat.get_transaction(tx.id).state=="OPEN"
    assert c.execute("SELECT state FROM atlas.storage_batches WHERE transaction_id=%s",(tx.id,)).fetchone()==("FAILED",)
    assert cat.get_table(t.id).revision==0

def test_empty(ctx):
    c,cat,t,tx,o=ctx
    with pytest.raises(InvalidRow):ParquetStager(cat,o).stage(tx.id,[])
    assert c.execute("SELECT state FROM atlas.storage_batches WHERE transaction_id=%s",(tx.id,)).fetchone()==("FAILED",)

def test_duplicate_stage(ctx):
    c,cat,t,tx,o=ctx;s=ParquetStager(cat,o);s.stage(tx.id,rows(3))
    with pytest.raises(Conflict):s.stage(tx.id,rows(3))

def test_owner_scope(ctx):
    c,cat,t,tx,o=ctx
    with pytest.raises(NotFound):ParquetStager(Catalog(c,"other"),o).stage(tx.id,rows(1))

def test_expired(ctx):
    c,cat,t,tx,o=ctx
    c.execute("UPDATE atlas.transactions SET created_at=clock_timestamp()-interval '2 hours',expires_at=clock_timestamp()-interval '1 hour' WHERE id=%s",(tx.id,))
    with pytest.raises(Conflict):ParquetStager(cat,o).stage(tx.id,rows(1))

def test_conditional_write(ctx,tmp_path):
    *_,o=ctx;k="probe/"+uuid.uuid4().hex;p=tmp_path/"file";p.write_bytes(b"first")
    o.put_once(k,p);p.write_bytes(b"other")
    with pytest.raises(Conflict):o.put_once(k,p)
    b=o.client.get_object(Bucket=o.bucket,Key=k)["Body"]
    try:assert b.read()==b"first"
    finally:b.close()

def test_corruption(ctx,tmp_path):
    c,cat,t,tx,o=ctx;f=ParquetStager(cat,o).stage(tx.id,rows(12)).files[0]
    p=tmp_path/"read";o.download_verified(f,p)
    b=bytearray(p.read_bytes());b[len(b)//2]^=1
    o.client.put_object(Bucket=o.bucket,Key=f.path,Body=bytes(b))
    with pytest.raises(IntegrityError,match="checksum"):o.download_verified(f,p)
    assert not p.exists()

def test_missing_object(ctx,tmp_path):
    c,cat,t,tx,o=ctx;f=ParquetStager(cat,o).stage(tx.id,rows(5)).files[0]
    o.client.delete_object(Bucket=o.bucket,Key=f.path)
    with pytest.raises(IntegrityError):o.download_verified(f,tmp_path/"read")

def test_partial_failure_invisible(ctx):
    c,cat,t,tx,o=ctx
    def input_rows():
        yield from rows(30)
        yield {"id":None,"region":None,"amount":None}
    with pytest.raises(InvalidRow):ParquetStager(cat,o).stage(tx.id,input_rows(),batch_rows=5,file_rows=10)
    assert c.execute("SELECT state,row_count,file_count FROM atlas.storage_batches WHERE transaction_id=%s",(tx.id,)).fetchone()==("FAILED",20,2)
    assert cat.get_snapshot(t.id).row_count==0 and cat.get_transaction(tx.id).state=="OPEN"

def test_all_types(ctx,tmp_path):
    c,cat,t,tx,o=ctx;ds=cat.list_datasets()[0]
    t=cat.create_table(ds.id,"Types",[FieldSpec(k.value,k,False) for k in LogicalType])
    tx=cat.begin(t.id,"append","types",{})
    r={"boolean":True,"int64":-8,"double":1.5,"utf8":"こんにちは","date":date(2025,1,2),"timestamp_utc":datetime(2025,1,2,tzinfo=timezone.utc)}
    f=ParquetStager(cat,o).stage(tx.id,[r]).files[0];p=tmp_path/"types";o.download_verified(f,p)
    assert tuple(pq.read_table(p).to_pylist()[0].values())==tuple(r.values())

def test_failed_upload(ctx):
    c,cat,t,tx,o=ctx
    class Broken(Objects):
        def put_once(self,*args):raise OSError("injected upload failure")
    with pytest.raises(OSError):ParquetStager(cat,Broken(o.client,o.bucket)).stage(tx.id,rows(3))
    assert c.execute("SELECT state FROM atlas.storage_batches WHERE transaction_id=%s",(tx.id,)).fetchone()==("FAILED",)
    assert cat.get_snapshot(t.id).row_count==0
