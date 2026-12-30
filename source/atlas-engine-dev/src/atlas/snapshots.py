"""ATF-1 append snapshot preparation and verified reconstruction; no publication."""
import hashlib,json,tempfile
from atlas.coordination import guarded
from pathlib import Path
from uuid import uuid4
from dataclasses import dataclass,asdict
from atlas.metadata import record,Conflict,NotFound
from atlas.models import DataFile,Manifest
from atlas.parquet_storage import Objects,IntegrityError

MAX_DOC=8*1024*1024
MAX_SEGMENT=1024*1024
MAX_FILES=10000
MAX_INVENTORY_BYTES=32*1024*1024

def canonical(doc):
    return json.dumps(doc,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode("utf-8")

def digest(b):return hashlib.sha256(b).hexdigest()

def file_doc(f):
    return {"id":str(f.id),"table_id":str(f.table_id),"schema_id":str(f.schema_id),"path":f.path,"sha256":f.sha256,"bytes":f.bytes,"rows":f.rows,"stats":f.stats}

def manifest_ref(m):
    return {"id":str(m.id),"path":m.path,"sha256":m.sha256,"bytes":m.bytes,"file_count":m.file_count}

@dataclass(frozen=True)
class Prepared:
    transaction_id:object;table_id:object;snapshot_id:object;parent_id:object;base_revision:int;revision:int;schema_id:object;path:str;sha256:str;bytes:int;row_count:int;file_count:int

class Documents:
    def __init__(self,objects):self.objects=objects
    def write(self,key,doc):
        b=canonical(doc)
        if not 0<len(b)<=MAX_DOC:raise IntegrityError("Document too large")
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"metadata.json";p.write_bytes(b);self.objects.put_once(key,p)
        self.verify(key,len(b),digest(b),doc)
        return len(b),digest(b)
    def verify(self,key,size,sha,expected):
        if not 0<size<=MAX_DOC:raise IntegrityError("Invalid metadata size")
        from botocore.exceptions import ClientError
        try:r=self.objects.client.get_object(Bucket=self.objects.bucket,Key=key)
        except ClientError as e:raise IntegrityError("Metadata object unavailable") from e
        body=r["Body"]
        try:
            if r["ContentLength"]!=size:raise IntegrityError("Metadata length mismatch")
            b=body.read(size+1)
            if len(b)!=size or digest(b)!=sha:raise IntegrityError("Metadata checksum mismatch")
            if b!=canonical(expected):raise IntegrityError("Metadata disagrees with catalog or format")
        finally:body.close()

class SnapshotEngine:
    def __init__(self,catalog,objects=None):
        self.cat=catalog;self.conn=catalog.conn;self.objects=objects or Objects();self.docs=Documents(self.objects)
        if not self.conn.autocommit:raise ValueError("Autocommit required")
    def _prep(self,txid):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM atlas.snapshot_preparations WHERE transaction_id=%s",(txid,))
            row=c.fetchone();return record(Prepared,row) if row else None
    def _staged(self,tx):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM atlas.storage_batches WHERE transaction_id=%s AND state='READY'",(tx.id,))
            b=c.fetchone()
            if not b:raise Conflict("No ready storage batch")
            c.execute("SELECT f.*,s.ordinal FROM atlas.staged_files s JOIN atlas.data_files f ON f.table_id=s.table_id AND f.id=s.file_id WHERE s.transaction_id=%s ORDER BY s.ordinal",(tx.id,))
            rows=c.fetchall()
        fs=[record(DataFile,r) for r in rows]
        if not fs or [r["ordinal"] for r in rows]!=list(range(len(fs))) or len(fs)!=b["file_count"] or sum(f.rows for f in fs)!=b["row_count"] or any(f.schema_id!=b["schema_id"] for f in fs):raise IntegrityError("Staged inventory mismatch")
        return b,fs
    def _manifest(self,m,files):
        return {"format_version":1,"kind":"manifest","id":str(m.id),"table_id":str(m.table_id),"file_count":len(files),"row_count":sum(f.rows for f in files),"files":[file_doc(f) for f in files]}
    def _snapshot(self,p,ms,operation="append"):
        return {"format_version":1,"kind":"snapshot","id":str(p.snapshot_id),"table_id":str(p.table_id),"parent_id":str(p.parent_id),"schema_id":str(p.schema_id),"revision":p.revision,"operation":operation,"row_count":p.row_count,"file_count":p.file_count,"manifests":[manifest_ref(m) for m in ms]}
    def _inventory(self,p,prepared=True,operation="append"):
        with self.cat._cur() as c:
            if prepared:
                c.execute("SELECT m.*,s.ordinal FROM atlas.prepared_manifests s JOIN atlas.manifests m ON m.table_id=s.table_id AND m.id=s.manifest_id WHERE s.transaction_id=%s ORDER BY s.ordinal",(p.transaction_id,))
            else:
                c.execute("SELECT m.*,s.ordinal FROM atlas.snapshot_manifests s JOIN atlas.manifests m ON m.table_id=s.table_id AND m.id=s.manifest_id WHERE s.snapshot_id=%s ORDER BY s.ordinal",(p.snapshot_id,))
            rows=c.fetchall()
        if (not rows and p.file_count!=0) or [r["ordinal"] for r in rows]!=list(range(len(rows))):raise IntegrityError("Manifest ordering mismatch")
        ms=[record(Manifest,r) for r in rows];fs=[]; inventory_bytes=0
        for m in ms:
            with self.cat._cur() as c:
                c.execute("SELECT f.*,s.ordinal FROM atlas.manifest_files s JOIN atlas.data_files f ON f.table_id=s.table_id AND f.id=s.file_id WHERE s.manifest_id=%s ORDER BY s.ordinal",(m.id,))
                rr=c.fetchall()
            files=[record(DataFile,r) for r in rr]
            if len(files)!=m.file_count or [r["ordinal"] for r in rr]!=list(range(len(rr))) or not files:raise IntegrityError("Manifest file inventory mismatch")
            self.docs.verify(m.path,m.bytes,m.sha256,self._manifest(m,files))
            inventory_bytes+=sum(len(canonical(file_doc(f))) for f in files)
            if inventory_bytes>MAX_INVENTORY_BYTES:raise IntegrityError("Inventory byte budget exceeded")
            fs.extend(files)
            if len(fs)>MAX_FILES:raise IntegrityError("Inventory too large")
        if len(fs)!=p.file_count or sum(f.rows for f in fs)!=p.row_count or len({f.id for f in fs})!=len(fs):raise IntegrityError("Snapshot totals mismatch")
        self.docs.verify(p.path,p.bytes,p.sha256,self._snapshot(p,ms,operation))
        return tuple(fs)
    def reconstruct_committed(self,table_id,snapshot_id=None):
        s=self.cat.get_snapshot(table_id,snapshot_id)
        if s.revision==0:
            if s.row_count!=0 or self.cat.snapshot_manifests(table_id,s.id):raise IntegrityError("Invalid initial snapshot")
            return ()
        with self.cat._cur() as c:
            c.execute("SELECT p.* FROM atlas.snapshot_preparations p JOIN atlas.commit_records r ON r.transaction_id=p.transaction_id AND r.snapshot_id=p.snapshot_id AND r.revision=p.revision JOIN atlas.transactions x ON x.id=r.transaction_id AND x.state='COMMITTED' WHERE p.table_id=%s AND p.snapshot_id=%s",(table_id,s.id))
            row=c.fetchone()
        if not row:raise IntegrityError("Committed snapshot document not registered")
        p=record(Prepared,row)
        if (s.revision,s.parent_id,s.schema_id,s.row_count,s.operation)!=(p.revision,p.parent_id,p.schema_id,p.row_count,row["operation"]):raise IntegrityError("Committed snapshot mismatch")
        return self._inventory(p,False,row["operation"])
    def reconstruct_prepared(self,txid):
        tx=self.cat.get_transaction(txid);p=self._prep(tx.id)
        if not p:raise NotFound("No prepared snapshot")
        if p.table_id!=tx.table_id or p.base_revision!=tx.base_revision or p.parent_id!=tx.base_snapshot_id:raise IntegrityError("Preparation parent mismatch")
        fs=self._inventory(p)
        b,staged=self._staged(tx)
        if p.schema_id!=b["schema_id"]:raise IntegrityError("Preparation schema mismatch")
        parent=self.reconstruct_committed(tx.table_id,tx.base_snapshot_id)
        if fs!=parent+tuple(staged):raise IntegrityError("Prepared inventory differs from parent plus staged files")
        return p,fs
    @guarded(by_transaction=True)
    def prepare(self,txid,segment_files=1000):
        if type(segment_files) is not int or not 1<=segment_files<=1000:raise ValueError("Invalid segment limit")
        tx=self.cat.get_transaction(txid)
        prior=self._prep(tx.id)
        if prior:return self.reconstruct_prepared(tx.id)[0]
        t=self.cat.get_table(tx.table_id)
        if tx.operation!="append" or tx.state!="STAGED" or t.revision!=tx.base_revision or t.current_snapshot_id!=tx.base_snapshot_id:raise Conflict("Transaction or base revision invalid")
        if not self.conn.execute("SELECT expires_at>clock_timestamp() FROM atlas.transactions WHERE id=%s",(tx.id,)).fetchone()[0]:raise Conflict("Transaction expired")
        b,staged=self._staged(tx)
        if b["schema_id"]!=t.current_schema_id:raise Conflict("Schema changed")
        parent=self.cat.get_snapshot(t.id,tx.base_snapshot_id)
        files=list(self.reconstruct_committed(t.id,parent.id))+staged
        if len(files)>MAX_FILES or len({f.id for f in files})!=len(files) or sum(f.rows for f in files)!=parent.row_count+b["row_count"]:raise IntegrityError("Invalid append inventory")
        if sum(len(canonical(file_doc(f))) for f in files)>MAX_INVENTORY_BYTES:raise IntegrityError("Inventory byte budget exceeded")
        self.objects.ensure()
        with tempfile.TemporaryDirectory() as tmp:
            for f in files:self.objects.download_verified(f,Path(tmp)/"verify.parquet")
        groups=[];group=[];size=0
        for f in files:
            n=len(canonical(file_doc(f)))+1
            if group and (len(group)>=segment_files or size+n>MAX_SEGMENT-2048):
                groups.append(group);group=[];size=0
            group.append(f);size+=n
        if group:groups.append(group)
        ms=[]
        for group in groups:
            mid=uuid4();m=Manifest(mid,t.id,f"tables/{t.id}/manifests/{mid}.json","",0,len(group))
            doc=self._manifest(m,group);n,h=self.docs.write(m.path,doc);ms.append(Manifest(mid,t.id,m.path,h,n,len(group)))
        sid=uuid4()
        p=Prepared(tx.id,t.id,sid,parent.id,t.revision,t.revision+1,t.current_schema_id,f"tables/{t.id}/snapshots/{sid}.json","",0,sum(f.rows for f in files),len(files))
        n,h=self.docs.write(p.path,self._snapshot(p,ms))
        p=Prepared(p.transaction_id,p.table_id,p.snapshot_id,p.parent_id,p.base_revision,p.revision,p.schema_id,p.path,h,n,p.row_count,p.file_count)
        with self.conn.transaction(),self.cat._cur() as c:
            latest=self.cat._table(c,t.id,True)
            existing=self._prep(tx.id)
            if existing:
                # Another preparer won. Its immutable documents are authoritative; verify outside lock.
                pass
            else:
                if latest.revision!=t.revision or latest.current_snapshot_id!=parent.id:raise Conflict("Base revision changed")
                c.execute("SELECT id FROM atlas.transactions WHERE id=%s AND state='STAGED' AND expires_at>clock_timestamp() FOR UPDATE",(tx.id,))
                if not c.fetchone():raise Conflict("Transaction no longer staged")
                for m,group in zip(ms,groups):
                    c.execute("INSERT INTO atlas.manifests(id,table_id,path,sha256,bytes,file_count) VALUES (%s,%s,%s,%s,%s,%s)",(m.id,m.table_id,m.path,m.sha256,m.bytes,m.file_count))
                    c.executemany("INSERT INTO atlas.manifest_files(table_id,manifest_id,file_id,ordinal) VALUES (%s,%s,%s,%s)",[(t.id,m.id,f.id,i) for i,f in enumerate(group)])
                c.execute("INSERT INTO atlas.snapshot_preparations(transaction_id,table_id,snapshot_id,parent_id,base_revision,revision,schema_id,path,sha256,bytes,row_count,file_count) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",tuple(asdict(p).values()))
                c.executemany("INSERT INTO atlas.prepared_manifests(table_id,transaction_id,manifest_id,ordinal) VALUES (%s,%s,%s,%s)",[(t.id,tx.id,m.id,i) for i,m in enumerate(ms)])
                self.cat._audit(c,t.id,"snapshot.prepare",{"transaction_id":str(tx.id),"snapshot_id":str(sid),"rows":p.row_count})
        return self.reconstruct_prepared(tx.id)[0]
