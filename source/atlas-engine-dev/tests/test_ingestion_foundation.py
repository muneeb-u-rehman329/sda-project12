"""Actual PostgreSQL constraints and disposable RustFS buckets, no ingestion execution."""
import hashlib,concurrent.futures,threading
from uuid import uuid4
from pathlib import Path
import pytest,psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from test_metadata import connect
from atlas.migrate import migrate
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.models import FieldSpec,LogicalType
from atlas.ingestion import IngestionCatalog,ingestion_buckets,MAX_SOURCE_BYTES
H=hashlib.sha256(b"abc").hexdigest()
@pytest.fixture
def c():
    name="atlas_test_"+uuid4().hex
    with connect("atlas_dev") as a:a.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        with connect(name) as conn:
            migrate(conn);yield conn
    finally:
        with connect("atlas_dev") as a:a.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
def repo(c,owner="alice"):return IngestionCatalog(Catalog(c,owner))
def upload(c,owner="alice",key="upload",size=3):
    return repo(c,owner).reserve_upload("sales.csv","csv",size,H,key)
def chunk(c,u,n=0,size=3,owner=None):
    c.execute("INSERT INTO ingestion.upload_chunks(owner_subject,upload_id,ordinal,bytes,sha256,path) VALUES (%s,%s,%s,%s,%s,%s)",(owner or u.owner_subject,u.id,n,size,H,f"uploads/{u.id}/chunks/{n}"))
def source(c,owner="alice"):
    u=upload(c,owner);chunk(c,u)
    c.execute("UPDATE ingestion.upload_sessions SET state='FINALIZED' WHERE id=%s",(u.id,))
    s=uuid4();c.execute("INSERT INTO ingestion.sources(id,owner_subject,upload_id,bytes,sha256) VALUES (%s,%s,%s,3,%s)",(s,owner,u.id,H));return s
def setup_job(c):
    owner="alice";cat=Catalog(c,owner);ds=cat.create_dataset("Sales");t=cat.create_table(ds.id,"Orders",[FieldSpec("id",LogicalType.INT64,False)])
    s=source(c);p=uuid4();v=uuid4()
    c.execute("INSERT INTO ingestion.validation_policies VALUES (%s,%s,'strict',0,0)",(v,owner))
    c.execute("INSERT INTO ingestion.schema_proposals(id,owner_subject,source_id,fields,sampled_rows,sampled_bytes) VALUES (%s,%s,%s,%s,1,3)",(p,owner,s,Jsonb([{"name":"id","type":"int64"}])))
    return cat,t,s,p,v
def job(c,setup,key="job",budget=67108864,owner="alice"):
    cat,t,s,p,v=setup;j=uuid4()
    c.execute("INSERT INTO ingestion.jobs(id,owner_subject,table_id,source_id,policy_id,proposal_id,base_revision,base_snapshot_id,schema_id,idempotency_key,request_hash,quarantine_budget) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",(j,owner,t.id,s,v,p,t.revision,t.current_snapshot_id,t.current_schema_id,key,H,budget))
    return j
def attempt(c,j,ordinal=1):
    c.execute("UPDATE ingestion.jobs SET state='RUNNING' WHERE id=%s AND state='QUEUED'",(j,))
    a=uuid4();c.execute("INSERT INTO ingestion.attempts(id,owner_subject,job_id,ordinal) VALUES (%s,'alice',%s,%s)",(a,j,ordinal));return a
def test_inventory(c):
    assert len(c.execute("SELECT tablename FROM pg_tables WHERE schemaname='ingestion'").fetchall())==16
    migrate(c);assert c.execute("SELECT count(*) FROM public.atlas_migrations").fetchone()==(10,)
def test_idempotency(c):
    u=upload(c);assert u==upload(c)
    with pytest.raises(Conflict):upload(c,size=4)
    with pytest.raises(NotFound):repo(c,"bob").get_upload(u.id)
@pytest.mark.parametrize("name",["../bad","/tmp/x","..","a\\b"])
def test_filename(c,name):
    with pytest.raises(ValueError):repo(c).reserve_upload(name,"csv",3,H,"x")
def test_owner_quota(c):
    upload(c,key="1",size=MAX_SOURCE_BYTES);upload(c,key="2",size=MAX_SOURCE_BYTES)
    with pytest.raises(psycopg.errors.CheckViolation):upload(c,key="3",size=1)
def test_global_quota(c):
    for i in range(4):upload(c,owner=str(i),size=MAX_SOURCE_BYTES)
    with pytest.raises(psycopg.errors.CheckViolation):upload(c,owner="5",size=1)
def test_concurrent_quota(c):
    upload(c,key="first",size=MAX_SOURCE_BYTES)
    b=threading.Barrier(2)
    def run(i):
        with connect(c.info.dbname) as conn:
            b.wait(timeout=5)
            try:upload(conn,key=str(i),size=MAX_SOURCE_BYTES);return True
            except psycopg.errors.CheckViolation:return False
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:assert sorted(pool.map(run,range(2)))==[False,True]
def test_chunk_bounds(c):
    u=upload(c,size=8388611)
    for n,s in [(0,3),(1,4),(2,3)]:
        with pytest.raises(psycopg.errors.CheckViolation):chunk(c,u,n,s)
    chunk(c,u,1,3);chunk(c,u,0,8388608)
    with pytest.raises(psycopg.errors.UniqueViolation):chunk(c,u,0,8388608)
    c.execute("UPDATE ingestion.upload_sessions SET state='FINALIZED' WHERE id=%s",(u.id,))
    with pytest.raises(psycopg.errors.CheckViolation):chunk(c,u,0,8388608)
def test_incomplete_and_immutable(c):
    u=upload(c)
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.upload_sessions SET state='FINALIZED' WHERE id=%s",(u.id,))
    chunk(c,u)
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.upload_chunks SET sha256=%s WHERE upload_id=%s",("0"*64,u.id))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.upload_sessions SET expected_bytes=4 WHERE id=%s",(u.id,))
def test_source_mismatch(c):
    u=upload(c);chunk(c,u);c.execute("UPDATE ingestion.upload_sessions SET state='FINALIZED' WHERE id=%s",(u.id,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("INSERT INTO ingestion.sources(id,owner_subject,upload_id,bytes,sha256) VALUES (%s,'alice',%s,3,%s)",(uuid4(),u.id,"0"*64))
def test_job_owner_and_state(c):
    z=setup_job(c);j=job(c,z);assert repo(c).get_job(j).state=="QUEUED"
    with pytest.raises(NotFound):repo(c,"bob").get_job(j)
    with pytest.raises(psycopg.errors.CheckViolation):job(c,z,key="bad",owner="bob")
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.jobs SET state='SUCCEEDED' WHERE id=%s",(j,))
    c.execute("UPDATE ingestion.jobs SET state='CANCELLED' WHERE id=%s",(j,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.jobs SET state='QUEUED' WHERE id=%s",(j,))
def test_active_table_and_attempt(c):
    z=setup_job(c);j=job(c,z);k=job(c,z,key="second")
    c.execute("UPDATE ingestion.jobs SET state='RUNNING' WHERE id=%s",(j,))
    with pytest.raises(psycopg.errors.UniqueViolation):c.execute("UPDATE ingestion.jobs SET state='RUNNING' WHERE id=%s",(k,))
    a=attempt(c,j)
    with pytest.raises(psycopg.errors.UniqueViolation):attempt(c,j,2)
    with pytest.raises(psycopg.errors.CheckViolation):attempt(c,j,5)
def test_mapping_scope(c):
    z=setup_job(c);cat,t,*_=z;j=job(c,z)
    c.execute("INSERT INTO ingestion.column_mappings VALUES ('alice',%s,%s,%s,'id',1)",(j,t.id,t.current_schema_id))
    with pytest.raises(psycopg.errors.ForeignKeyViolation):c.execute("INSERT INTO ingestion.column_mappings VALUES ('alice',%s,%s,%s,'missing',9)",(j,t.id,t.current_schema_id))
def test_progress(c):
    z=setup_job(c);j=job(c,z);a=attempt(c,j)
    c.execute("INSERT INTO ingestion.progress(owner_subject,job_id,attempt_id,bytes_read,processed_rows,valid_rows,rejected_rows) VALUES ('alice',%s,%s,2,2,1,1)",(j,a))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.progress SET bytes_read=1 WHERE attempt_id=%s",(a,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.progress SET bytes_read=4 WHERE attempt_id=%s",(a,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.progress SET processed_rows=3 WHERE attempt_id=%s",(a,))
def test_quarantine_budget(c):
    z=setup_job(c);j=job(c,z,budget=4);a=attempt(c,j)
    def add(n):
        f=uuid4();c.execute("INSERT INTO ingestion.quarantine_files VALUES (%s,'alice',%s,%s,%s,%s,%s,3,1)",(f,j,a,n,f"jobs/{j}/attempts/{a}/{f}.jsonl",H))
    add(0)
    with pytest.raises(psycopg.errors.CheckViolation):add(1)
def test_lease_bounds(c):
    z=setup_job(c);j=job(c,z);a=attempt(c,j)
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("INSERT INTO ingestion.worker_leases VALUES ('alice',%s,%s,'worker',1,%s,now(),now()+interval '46 seconds')",(j,a,uuid4()))
    c.execute("INSERT INTO ingestion.worker_leases VALUES ('alice',%s,%s,'worker',1,%s,now(),now()+interval '45 seconds')",(j,a,uuid4()))
def test_receipt_requires_commit(c):
    z=setup_job(c);j=job(c,z);a=attempt(c,j)
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("INSERT INTO ingestion.receipts(owner_subject,job_id,attempt_id,transaction_id,accepted_rows,rejected_rows) VALUES ('alice',%s,%s,%s,1,0)",(j,a,uuid4()))
def test_bucket_separation(tmp_path):
    s,q=ingestion_buckets(uuid4().hex[:12]);p=tmp_path/"probe";p.write_bytes(b"abc")
    try:
        s.ensure();q.ensure();s.put_once("probe",p)
        assert not q.client.list_objects_v2(Bucket=q.bucket).get("Contents")
        q.put_once("probe",p)
        for o in (s,q):
            b=o.client.get_object(Bucket=o.bucket,Key="probe")["Body"]
            try:assert hashlib.sha256(b.read()).hexdigest()==H
            finally:b.close()
    finally:
        for o in (s,q):
            o.client.delete_object(Bucket=o.bucket,Key="probe");o.client.delete_bucket(Bucket=o.bucket)

def test_lease_fence(c):
    z=setup_job(c);j=job(c,z);a=attempt(c,j);f=uuid4()
    c.execute("INSERT INTO ingestion.worker_leases VALUES ('alice',%s,%s,'worker',1,%s,now()-interval '2 seconds',now()+interval '40 seconds')",(j,a,f))
    c.execute("UPDATE ingestion.worker_leases SET heartbeat_at=now(),expires_at=now()+interval '45 seconds' WHERE job_id=%s",(j,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.worker_leases SET generation=2,fence=%s WHERE job_id=%s",(uuid4(),j))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.worker_leases SET fence=%s WHERE job_id=%s",(uuid4(),j))

def test_cancel_guard(c):
    z=setup_job(c);j=job(c,z);attempt(c,j)
    c.execute("UPDATE ingestion.jobs SET state='STAGED',cancel_requested=true WHERE id=%s",(j,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.jobs SET state='COMMITTING' WHERE id=%s",(j,))
    with pytest.raises(psycopg.errors.CheckViolation):c.execute("UPDATE ingestion.jobs SET cancel_requested=false WHERE id=%s",(j,))
