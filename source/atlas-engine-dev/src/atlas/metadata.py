"""Owner-scoped catalog repository. Publication of nonempty snapshots is intentionally absent."""
import hashlib,json
from uuid import uuid4
from dataclasses import fields
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from atlas.models import Dataset,Table,Column,SchemaVersion,Snapshot,Transaction,FieldSpec,Manifest,DataFile,CommitRecord,ReaderLease,MaintenanceJob,AuditEvent
class NotFound(Exception):pass
class Conflict(Exception):pass

def text_value(value,max_length=128):
    if not isinstance(value,str) or not 1<=len(value)<=max_length or value!=value.strip() or "\x00" in value:
        raise ValueError("Invalid name or identifier")
    return value

def canonical_hash(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()).hexdigest()

def record(cls,row):
    if row is None:raise NotFound("Resource not found")
    return cls(**{f.name:row[f.name] for f in fields(cls)})

class Catalog:
    """Accepts an authenticated subject from a trusted service, not an authentication system."""
    def __init__(self,conn,owner):
        self.conn=conn;self.owner=text_value(owner,256)
    def _cur(self):
        return self.conn.cursor(row_factory=dict_row)
    def _audit(self,cur,table,action,detail):
        cur.execute("INSERT INTO atlas.audit_events(id,table_id,actor,action,detail) VALUES (%s,%s,%s,%s,%s)",(uuid4(),table,self.owner,action,Jsonb(detail)))
    def create_dataset(self,name):
        name=text_value(name);did=uuid4()
        with self.conn.transaction(),self._cur() as cur:
            cur.execute("INSERT INTO atlas.datasets(id,name,owner_subject) VALUES (%s,%s,%s) RETURNING *",(did,name,self.owner))
            result=record(Dataset,cur.fetchone());self._audit(cur,None,"dataset.create",{"dataset_id":str(did)})
            return result
    def list_datasets(self):
        with self._cur() as cur:
            cur.execute("SELECT * FROM atlas.datasets WHERE owner_subject=%s ORDER BY name,id",(self.owner,))
            return [record(Dataset,r) for r in cur.fetchall()]
    def create_table(self,dataset_id,name,columns):
        name=text_value(name)
        if not isinstance(columns,(list,tuple)) or not 1<=len(columns)<=1024 or any(not isinstance(c,FieldSpec) for c in columns):
            raise ValueError("Expected 1–1024 field definitions")
        if len({c.name for c in columns})!=len(columns):raise ValueError("Duplicate field name")
        tid,sid,snap=uuid4(),uuid4(),uuid4()
        with self.conn.transaction(),self._cur() as cur:
            cur.execute("SELECT id FROM atlas.datasets WHERE id=%s AND owner_subject=%s",(dataset_id,self.owner))
            if cur.fetchone() is None:raise NotFound("Dataset not found")
            cur.execute("INSERT INTO atlas.tables(id,dataset_id,name,current_snapshot_id,current_schema_id,next_field_id) VALUES (%s,%s,%s,%s,%s,%s) RETURNING *",(tid,dataset_id,name,snap,sid,len(columns)+1))
            table=record(Table,cur.fetchone())
            cur.execute("INSERT INTO atlas.schema_versions(id,table_id,version) VALUES (%s,%s,1)",(sid,tid))
            cur.executemany("INSERT INTO atlas.columns(table_id,schema_id,field_id,name,logical_type,nullable,ordinal) VALUES (%s,%s,%s,%s,%s,%s,%s)",[(tid,sid,i+1,c.name,c.logical_type.value,c.nullable,i) for i,c in enumerate(columns)])
            cur.execute("INSERT INTO atlas.snapshots(id,table_id,revision,schema_id,operation,row_count) VALUES (%s,%s,0,%s,'create',0)",(snap,tid,sid))
            self._audit(cur,tid,"table.create",{"revision":0})
            return table
    def _table(self,cur,tid,lock=False):
        cur.execute("SELECT t.* FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=%s AND d.owner_subject=%s"+(" FOR UPDATE OF t" if lock else ""),(tid,self.owner))
        return record(Table,cur.fetchone())
    def get_table(self,tid):
        with self._cur() as cur:return self._table(cur,tid)
    def list_tables(self,dataset_id):
        with self._cur() as cur:
            cur.execute("SELECT t.* FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE d.id=%s AND d.owner_subject=%s ORDER BY t.name,t.id",(dataset_id,self.owner))
            return [record(Table,r) for r in cur.fetchall()]
    def columns(self,tid,schema_id=None):
        with self._cur() as cur:
            t=self._table(cur,tid);sid=schema_id or t.current_schema_id
            cur.execute("SELECT id FROM atlas.schema_versions WHERE table_id=%s AND id=%s",(tid,sid))
            if cur.fetchone() is None:raise NotFound("Schema not found")
            cur.execute("SELECT * FROM atlas.columns WHERE table_id=%s AND schema_id=%s ORDER BY ordinal",(tid,sid))
            return [record(Column,r) for r in cur.fetchall()]
    def snapshots(self,tid):
        with self._cur() as cur:
            self._table(cur,tid);cur.execute("SELECT * FROM atlas.snapshots WHERE table_id=%s ORDER BY revision DESC",(tid,))
            return [record(Snapshot,r) for r in cur.fetchall()]
    def begin(self,tid,operation,idempotency_key,payload,ttl_seconds=900,expected_revision=None):
        if operation not in ("append","update","delete","restore","schema","compact"):raise ValueError("Unknown operation")
        text_value(idempotency_key)
        if type(ttl_seconds) is not int or not 1<=ttl_seconds<=3600:raise ValueError("Invalid TTL")
        if expected_revision is not None and (type(expected_revision) is not int or expected_revision<0):raise ValueError("Invalid base revision")
        digest=canonical_hash({"operation":operation,"payload":payload,"expected_revision":expected_revision,"ttl_seconds":ttl_seconds})
        with self.conn.transaction(),self._cur() as cur:
            t=self._table(cur,tid,True)
            cur.execute("SELECT * FROM atlas.transactions WHERE table_id=%s AND owner_subject=%s AND idempotency_key=%s",(tid,self.owner,idempotency_key))
            prior=cur.fetchone()
            if prior:
                if prior["request_hash"]!=digest:raise Conflict("Idempotency key reused with different request")
                return record(Transaction,prior)
            if expected_revision is not None and t.revision!=expected_revision:raise Conflict("Stale table revision")
            cur.execute("INSERT INTO atlas.transactions(id,table_id,owner_subject,base_revision,base_snapshot_id,operation,request_hash,idempotency_key,expires_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp()+make_interval(secs=>%s)) RETURNING *",(uuid4(),tid,self.owner,t.revision,t.current_snapshot_id,operation,digest,idempotency_key,ttl_seconds))
            result=record(Transaction,cur.fetchone());self._audit(cur,tid,"transaction.begin",{"transaction_id":str(result.id)})
            return result
    def get_transaction(self,tid):
        with self._cur() as cur:
            cur.execute("SELECT x.* FROM atlas.transactions x JOIN atlas.tables t ON t.id=x.table_id JOIN atlas.datasets d ON d.id=t.dataset_id WHERE x.id=%s AND x.owner_subject=%s AND d.owner_subject=%s",(tid,self.owner,self.owner))
            return record(Transaction,cur.fetchone())

    def get_schema(self,tid,schema_id=None):
        with self._cur() as cur:
            t=self._table(cur,tid);sid=schema_id or t.current_schema_id
            cur.execute("SELECT * FROM atlas.schema_versions WHERE table_id=%s AND id=%s",(tid,sid))
            return record(SchemaVersion,cur.fetchone())
    def get_snapshot(self,tid,snapshot_id=None):
        with self._cur() as cur:
            t=self._table(cur,tid);sid=snapshot_id or t.current_snapshot_id
            cur.execute("SELECT * FROM atlas.snapshots WHERE table_id=%s AND id=%s",(tid,sid))
            return record(Snapshot,cur.fetchone())
    def snapshot_manifests(self,tid,snapshot_id):
        with self._cur() as cur:
            self._table(cur,tid)
            cur.execute("SELECT id FROM atlas.snapshots WHERE table_id=%s AND id=%s",(tid,snapshot_id))
            if cur.fetchone() is None:raise NotFound("Snapshot not found")
            cur.execute("SELECT m.* FROM atlas.snapshot_manifests sm JOIN atlas.manifests m ON m.table_id=sm.table_id AND m.id=sm.manifest_id WHERE sm.table_id=%s AND sm.snapshot_id=%s ORDER BY sm.ordinal",(tid,snapshot_id))
            return [record(Manifest,r) for r in cur.fetchall()]
    def manifest_files(self,tid,manifest_id):
        with self._cur() as cur:
            self._table(cur,tid)
            cur.execute("SELECT id FROM atlas.manifests WHERE table_id=%s AND id=%s",(tid,manifest_id))
            if cur.fetchone() is None:raise NotFound("Manifest not found")
            cur.execute("SELECT f.* FROM atlas.manifest_files mf JOIN atlas.data_files f ON f.table_id=mf.table_id AND f.id=mf.file_id WHERE mf.table_id=%s AND mf.manifest_id=%s ORDER BY mf.ordinal",(tid,manifest_id))
            return [record(DataFile,r) for r in cur.fetchall()]
    def get_commit(self,transaction_id):
        tx=self.get_transaction(transaction_id)
        with self._cur() as cur:
            cur.execute("SELECT * FROM atlas.commit_records WHERE table_id=%s AND transaction_id=%s",(tx.table_id,tx.id))
            return record(CommitRecord,cur.fetchone())
    def leases(self,tid):
        with self._cur() as cur:
            self._table(cur,tid);cur.execute("SELECT * FROM atlas.reader_leases WHERE table_id=%s AND owner_subject=%s ORDER BY expires_at,id",(tid,self.owner))
            return [record(ReaderLease,r) for r in cur.fetchall()]
    def jobs(self,tid):
        with self._cur() as cur:
            self._table(cur,tid);cur.execute("SELECT * FROM atlas.maintenance_jobs WHERE table_id=%s ORDER BY created_at,id",(tid,))
            return [record(MaintenanceJob,r) for r in cur.fetchall()]
    def audit_events(self,tid):
        with self._cur() as cur:
            self._table(cur,tid);cur.execute("SELECT * FROM atlas.audit_events WHERE table_id=%s ORDER BY occurred_at,id",(tid,))
            return [record(AuditEvent,r) for r in cur.fetchall()]
