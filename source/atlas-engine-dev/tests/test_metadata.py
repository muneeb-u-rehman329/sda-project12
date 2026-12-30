import concurrent.futures
import hashlib
import os
import threading
from pathlib import Path
from uuid import uuid4
from datetime import datetime,timezone,timedelta
import pytest
import psycopg
from psycopg import sql
from atlas.connections import db
from atlas.metadata import Catalog,Conflict,NotFound,canonical_hash
from atlas.models import FieldSpec,LogicalType
from atlas.migrate import migrate,ROOT

def connect(name):
    return psycopg.connect(host=os.environ["ATLAS_DB_HOST"],dbname=name,user="atlas_dev",password=os.environ["ATLAS_DB_PASSWORD"],autocommit=True,connect_timeout=5)

@pytest.fixture(scope="module")
def database():
    name="atlas_test_"+uuid4().hex
    with connect("atlas_dev") as admin:admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        with connect(name) as c:migrate(c)
        yield name
    finally:
        with connect("atlas_dev") as admin:admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))

@pytest.fixture
def c(database):
    with connect(database) as conn:yield conn

@pytest.fixture
def table(c):
    cat=Catalog(c,"owner-"+uuid4().hex)
    ds=cat.create_dataset("Sales")
    t=cat.create_table(ds.id,"Orders",[FieldSpec("id",LogicalType.INT64,False),FieldSpec("city",LogicalType.UTF8)])
    return cat,ds,t

@pytest.mark.parametrize("name",[""," "," bad","bad ","x"*129,"bad\x00"])
def test_invalid_field_name(name):
    with pytest.raises(ValueError):FieldSpec(name,LogicalType.INT64)

@pytest.mark.parametrize("kind",list(LogicalType))
def test_supported_types(kind):
    assert FieldSpec("x",kind).logical_type==kind

def test_canonical_hash():
    assert canonical_hash({"a":1,"b":2})==canonical_hash({"b":2,"a":1})
    assert canonical_hash({"a":1})!=canonical_hash({"a":2})
    with pytest.raises(ValueError):canonical_hash({"a":float("nan")})

def test_schema_inventory(c):
    names={r[0] for r in c.execute("SELECT tablename FROM pg_tables WHERE schemaname='atlas'")}
    assert names=={"datasets","tables","schema_versions","columns","snapshots","manifests","data_files","transactions","commit_records","reader_leases","maintenance_jobs","audit_events","snapshot_manifests","manifest_files","storage_batches","staged_files","snapshot_preparations","prepared_manifests","schema_documents","orphan_observations","gc_events"}

def test_migration_repeat(c):
    migrate(c);migrate(c)
    assert c.execute("SELECT count(*) FROM public.atlas_migrations").fetchone()==(10,)

def test_migration_checksum(c,tmp_path):
    for f in ROOT.glob("*.sql"):(tmp_path/f.name).write_bytes(f.read_bytes())
    p=next(tmp_path.glob("*.up.sql"));p.write_text(p.read_text()+"\n-- changed")
    with pytest.raises(RuntimeError,match="checksum"):migrate(c,root=tmp_path)

def test_migration_atomic_failure(c,tmp_path):
    for f in ROOT.glob("*.sql"):(tmp_path/f.name).write_bytes(f.read_bytes())
    (tmp_path/"011_bad.up.sql").write_text("CREATE TABLE atlas.must_rollback(id int); SELECT broken_function();")
    with pytest.raises(psycopg.Error):migrate(c,root=tmp_path)
    assert c.execute("SELECT to_regclass('atlas.must_rollback')").fetchone()==(None,)
    assert c.execute("SELECT count(*) FROM public.atlas_migrations").fetchone()==(10,)

def test_down_up_roundtrip(c):
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('ingestion.publication_runs')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('ingestion.job_control')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('ingestion.validation_results')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('ingestion.schema_approvals')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regnamespace('ingestion')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('atlas.gc_events')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('atlas.schema_documents')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('atlas.snapshot_preparations')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regclass('atlas.storage_batches')").fetchone()==(None,)
    migrate(c,"down")
    assert c.execute("SELECT to_regnamespace('atlas')").fetchone()==(None,)
    migrate(c)
    assert c.execute("SELECT to_regclass('atlas.snapshots')").fetchone()[0]

def test_dev_downgrade_forbidden():
    with connect("atlas_dev") as conn:
        with pytest.raises(RuntimeError,match="disposable"):migrate(conn,"down")

def test_initial_snapshot(table):
    cat,ds,t=table
    assert t.revision==0 and t.next_field_id==3
    s=cat.snapshots(t.id)[0]
    assert (s.id,s.schema_id,s.row_count,s.operation,s.parent_id)==(t.current_snapshot_id,t.current_schema_id,0,"create",None)
    assert cat.get_table(t.id)==t and cat.list_tables(ds.id)==[t]

def test_stable_fields(table):
    cat,_,t=table
    cols=cat.columns(t.id)
    assert [(x.field_id,x.name,x.physical_name,x.nullable) for x in cols]==[(1,"id","f_1",False),(2,"city","f_2",True)]
    assert cat.columns(t.id,t.current_schema_id)==cols

def test_duplicate_names(table):
    cat,ds,t=table
    with pytest.raises(psycopg.errors.UniqueViolation):cat.create_dataset(ds.name)
    with pytest.raises(psycopg.errors.UniqueViolation):cat.create_table(ds.id,t.name,[FieldSpec("x",LogicalType.UTF8)])
    with pytest.raises(ValueError):cat.create_table(ds.id,"duplicate",[FieldSpec("x",LogicalType.UTF8)]*2)

def test_owner_scope(table,c):
    cat,ds,t=table;other=Catalog(c,"different-owner")
    assert ds not in other.list_datasets() and other.list_tables(ds.id)==[]
    for call in (lambda:other.get_table(t.id),lambda:other.columns(t.id),lambda:other.snapshots(t.id),lambda:other.create_table(ds.id,"x",[FieldSpec("x",LogicalType.UTF8)]),lambda:other.begin(t.id,"append","k",{})):
        with pytest.raises(NotFound):call()

def test_tx_idempotency(table,c):
    cat,_,t=table
    x=cat.begin(t.id,"append","same",{"b":2,"a":1},expected_revision=0)
    y=cat.begin(t.id,"append","same",{"a":1,"b":2},expected_revision=0)
    assert x==y and cat.get_transaction(x.id)==x and x.state=="OPEN"
    assert x.base_snapshot_id==t.current_snapshot_id and x.base_revision==0
    assert c.execute("SELECT count(*) FROM atlas.transactions WHERE table_id=%s",(t.id,)).fetchone()==(1,)
    with pytest.raises(Conflict):cat.begin(t.id,"append","same",{"a":9},expected_revision=0)
    with pytest.raises(NotFound):Catalog(c,"other").get_transaction(x.id)

def test_expected_revision_conflict(table):
    cat,_,t=table
    with pytest.raises(Conflict):cat.begin(t.id,"append","stale",{},expected_revision=9)

@pytest.mark.parametrize("operation,ttl", [("invalid",900),("append",0),("append",3601),("append",True)])
def test_invalid_transaction(table,operation,ttl):
    cat,_,t=table
    with pytest.raises(ValueError):cat.begin(t.id,operation,"k",{},ttl_seconds=ttl)

def test_concurrent_begin(database,table):
    cat,_,t=table;barrier=threading.Barrier(4)
    def writer(_):
        with connect(database) as conn:
            barrier.wait(timeout=8)
            return Catalog(conn,cat.owner).begin(t.id,"append","concurrent",{"same":True}).id
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:ids=list(ex.map(writer,range(4)))
    assert len(set(ids))==1

def test_audit_creation(table,c):
    cat,_,t=table;cat.begin(t.id,"append","audit",{})
    assert {x[0] for x in c.execute("SELECT action FROM atlas.audit_events WHERE actor=%s",(cat.owner,))}=={"dataset.create","table.create","transaction.begin"}

def test_atomic_table_rollback(table,c):
    cat,ds,_=table
    with pytest.raises(RuntimeError):
        with c.transaction():
            cat.create_table(ds.id,"rolled_back",[FieldSpec("x",LogicalType.UTF8)])
            raise RuntimeError("abort")
    assert "rolled_back" not in [t.name for t in cat.list_tables(ds.id)]

def test_cross_table_schema(table,c):
    cat,ds,t=table;other=cat.create_table(ds.id,"Other",[FieldSpec("x",LogicalType.UTF8)])
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        c.execute("INSERT INTO atlas.data_files(id,table_id,path,sha256,bytes,rows,schema_id) VALUES (%s,%s,%s,%s,1,1,%s)",(fid:=uuid4(),t.id,f"tables/{t.id}/data/{fid}.parquet","a"*64,other.current_schema_id))

@pytest.mark.parametrize("bad",["bad_path","bad_hash","negative_rows","zero_bytes"])
def test_file_constraints(table,c,bad):
    _,_,t=table;fid=uuid4()
    path=f"tables/{t.id}/data/{fid}.parquet";digest="a"*64;rows=1;size=1
    if bad=="bad_path":path="other/file.parquet"
    if bad=="bad_hash":digest="wrong"
    if bad=="negative_rows":rows=-1
    if bad=="zero_bytes":size=0
    with pytest.raises(psycopg.errors.CheckViolation):
        c.execute("INSERT INTO atlas.data_files(id,table_id,path,sha256,bytes,rows,schema_id) VALUES (%s,%s,%s,%s,%s,%s,%s)",(fid,t.id,path,digest,size,rows,t.current_schema_id))

def test_revision_pointer_guard(table,c):
    _,_,t=table
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE atlas.tables SET revision=2 WHERE id=%s",(t.id,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE atlas.tables SET next_field_id=1 WHERE id=%s",(t.id,))
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        c.execute("UPDATE atlas.tables SET revision=1,current_snapshot_id=%s WHERE id=%s",(uuid4(),t.id))

def test_parent_guard(table,c):
    _,_,t=table
    with pytest.raises(psycopg.errors.CheckViolation):
        c.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,2,%s,%s,'append',0)",(uuid4(),t.id,t.current_snapshot_id,t.current_schema_id))

def test_revision_advance_metadata_only(table,c):
    cat,_,t=table;sid=uuid4()
    with c.transaction():
        c.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,1,%s,%s,'schema',0)",(sid,t.id,t.current_snapshot_id,t.current_schema_id))
        c.execute("UPDATE atlas.tables SET revision=1,current_snapshot_id=%s WHERE id=%s",(sid,t.id))
    assert cat.get_table(t.id).revision==1
    assert [x.revision for x in cat.snapshots(t.id)]==[1,0]

def test_immutable_snapshot(table,c):
    _,_,t=table
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE atlas.snapshots SET row_count=5 WHERE id=%s",(t.current_snapshot_id,))

def test_all_reference_models(table,c):
    cat,_,t=table;fid,mid,jid,lid=uuid4(),uuid4(),uuid4(),uuid4()
    c.execute("INSERT INTO atlas.data_files(id,table_id,path,sha256,bytes,rows,schema_id) VALUES (%s,%s,%s,%s,100,5,%s)",(fid,t.id,f"tables/{t.id}/data/{fid}.parquet","a"*64,t.current_schema_id))
    c.execute("INSERT INTO atlas.manifests(id,table_id,path,sha256,bytes,file_count) VALUES (%s,%s,%s,%s,100,1)",(mid,t.id,f"tables/{t.id}/manifests/{mid}.json","b"*64))
    c.execute("INSERT INTO atlas.manifest_files VALUES (%s,%s,%s,0)",(t.id,mid,fid))
    c.execute("INSERT INTO atlas.reader_leases(id,table_id,snapshot_id,owner_subject,expires_at) VALUES (%s,%s,%s,%s,clock_timestamp()+interval '1 minute')",(lid,t.id,t.current_snapshot_id,cat.owner))
    c.execute("INSERT INTO atlas.maintenance_jobs(id,table_id,kind,state) VALUES (%s,%s,'compact','PENDING')",(jid,t.id))
    assert c.execute("SELECT count(*) FROM atlas.manifest_files WHERE manifest_id=%s",(mid,)).fetchone()==(1,)
    assert c.execute("SELECT count(*) FROM atlas.reader_leases WHERE id=%s",(lid,)).fetchone()==(1,)
    assert c.execute("SELECT count(*) FROM atlas.maintenance_jobs WHERE id=%s",(jid,)).fetchone()==(1,)
    # Raw metadata-only fixture, NOT storage verified or transaction engine publication.
    x=cat.begin(t.id,"append","commit-fixture",{});sid=uuid4()
    with c.transaction():
        c.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,1,%s,%s,'append',5)",(sid,t.id,t.current_snapshot_id,t.current_schema_id))
        c.execute("INSERT INTO atlas.snapshot_manifests VALUES (%s,%s,%s,0)",(t.id,sid,mid))
        c.execute("INSERT INTO atlas.commit_records(transaction_id,table_id,snapshot_id,revision) VALUES (%s,%s,%s,1)",(x.id,t.id,sid))
        c.execute("UPDATE atlas.transactions SET state='COMMITTED' WHERE id=%s",(x.id,))
        c.execute("UPDATE atlas.tables SET revision=1,current_snapshot_id=%s WHERE id=%s",(sid,t.id))
    assert c.execute("SELECT revision FROM atlas.commit_records WHERE transaction_id=%s",(x.id,)).fetchone()==(1,)
    with pytest.raises(psycopg.errors.UniqueViolation):
        c.execute("INSERT INTO atlas.commit_records(transaction_id,table_id,snapshot_id,revision) VALUES (%s,%s,%s,1)",(x.id,t.id,sid))

    assert cat.get_schema(t.id).version==1
    assert cat.get_snapshot(t.id).id==sid
    assert [m.id for m in cat.snapshot_manifests(t.id,sid)]==[mid]
    assert [f.id for f in cat.manifest_files(t.id,mid)]==[fid]
    assert cat.get_commit(x.id).snapshot_id==sid
    assert [l.id for l in cat.leases(t.id)]==[lid]
    assert [j.id for j in cat.jobs(t.id)]==[jid]
    assert {a.action for a in cat.audit_events(t.id)}=={"table.create","transaction.begin"}

def test_cross_table_manifest_link(table,c):
    cat,ds,t=table;other=cat.create_table(ds.id,"Other",[FieldSpec("x",LogicalType.INT64)])
    mid=uuid4()
    c.execute("INSERT INTO atlas.manifests(id,table_id,path,sha256,bytes,file_count) VALUES (%s,%s,%s,%s,100,0)",(mid,other.id,f"tables/{other.id}/manifests/{mid}.json","a"*64))
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        c.execute("INSERT INTO atlas.snapshot_manifests VALUES (%s,%s,%s,0)",(t.id,t.current_snapshot_id,mid))
    with pytest.raises(NotFound):cat.manifest_files(t.id,mid)

def test_read_metadata_owner_scope(table,c):
    cat,_,t=table;other=Catalog(c,"stranger")
    for call in (lambda:other.get_schema(t.id),lambda:other.get_snapshot(t.id),lambda:other.snapshot_manifests(t.id,t.current_snapshot_id),lambda:other.jobs(t.id),lambda:other.leases(t.id),lambda:other.audit_events(t.id)):
        with pytest.raises(NotFound):call()
