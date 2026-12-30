"""Atomic metadata-only schema evolution; no data-file rewrites."""
from atlas.coordination import guarded
from dataclasses import asdict,replace
from pathlib import Path
from uuid import uuid4
import tempfile
import pyarrow.compute as pc
import pyarrow.parquet as pq
from atlas.models import Column,FieldSpec,LogicalType,CommitRecord
from atlas.metadata import Conflict,record,canonical_hash
from atlas.parquet_storage import IntegrityError,arrow_schema
from atlas.snapshots import SnapshotEngine,Prepared,canonical,digest
from atlas.transactions import Transactions

WIDEN={("int64","double"),("date","timestamp_utc")}

def schema_doc(tid,sid,version,cols):
    return {"format_version":1,"kind":"schema","table_id":str(tid),"id":str(sid),"version":version,
        "columns":[{"field_id":c.field_id,"name":c.name,"physical_name":c.physical_name,"logical_type":c.logical_type,"nullable":c.nullable,"ordinal":c.ordinal} for c in cols]}

def apply_changes(cols,changes,next_id,sid):
    if not isinstance(changes,list) or not 1<=len(changes)<=32:raise ValueError("Expected 1–32 changes")
    cols=list(cols);table_id=cols[0].table_id
    for change in changes:
        if not isinstance(change,dict):raise ValueError("Invalid change")
        op=change.get("op")
        keys={"add":{"op","name","type"},"rename":{"op","name","new_name"},"drop":{"op","name"},"widen":{"op","name","type"}}
        if not isinstance(op,str) or op not in keys or set(change)!=keys[op]:raise ValueError("Invalid schema operation")
        name=change["name"]
        if not isinstance(name,str):raise ValueError("Invalid name")
        existing=next((c for c in cols if c.name==name),None)
        if op=="add":
            f=FieldSpec(name,LogicalType(change["type"]),True)
            if existing:raise ValueError("Duplicate column")
            cols.append(Column(table_id,sid,next_id,f.name,f.logical_type.value,True,len(cols)));next_id+=1
        else:
            if not existing:raise ValueError("Unknown column")
            i=cols.index(existing)
            if op=="rename":
                f=FieldSpec(change["new_name"],LogicalType(existing.logical_type),existing.nullable)
                if any(c.name==f.name for c in cols):raise ValueError("Duplicate column")
                cols[i]=replace(existing,name=f.name)
            elif op=="drop":cols.pop(i)
            else:
                dest=LogicalType(change["type"]).value
                if (existing.logical_type,dest) not in WIDEN:raise ValueError("Unsupported widening")
                cols[i]=replace(existing,logical_type=dest)
        if not 1<=len(cols)<=1024:raise ValueError("Schema width outside bounds")
    return [replace(c,schema_id=sid,ordinal=i) for i,c in enumerate(cols)],next_id

class SchemaEngine:
    def __init__(self,cat,objects=None):
        self.cat=cat;self.conn=cat.conn;self.engine=SnapshotEngine(cat,objects);self.tx=Transactions(cat,objects)
    def _write_doc(self,tid,sid,version,cols):
        doc=schema_doc(tid,sid,version,cols);b=canonical(doc);path=f"tables/{tid}/schemas/{sid}.json"
        self.engine.objects.ensure()
        try:self.engine.docs.write(path,doc)
        except Conflict:self.engine.docs.verify(path,len(b),digest(b),doc)
        return path,digest(b),len(b)
    @guarded(by_transaction=False)
    def ensure_document(self,tid,sid):
        """Backfill existing schema without changing any table revision."""
        s=self.cat.get_schema(tid,sid);cols=self.cat.columns(tid,sid)
        row=self.conn.execute("SELECT path,bytes,sha256 FROM atlas.schema_documents WHERE schema_id=%s AND table_id=%s",(sid,tid)).fetchone()
        if row:
            self.engine.docs.verify(*row,schema_doc(tid,sid,s.version,cols));return
        if s.version!=1:raise IntegrityError("Missing evolved schema document")
        path,h,n=self._write_doc(tid,sid,s.version,cols)
        with self.conn.transaction():
            self.conn.execute("INSERT INTO atlas.schema_documents VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",(tid,sid,path,h,n))
        row=self.conn.execute("SELECT path,bytes,sha256 FROM atlas.schema_documents WHERE schema_id=%s AND table_id=%s",(sid,tid)).fetchone()
        if row is None:raise IntegrityError("Schema document registration conflict")
        self.engine.docs.verify(*row,schema_doc(tid,sid,s.version,cols))
    def _check_files(self,tid,files,target):
        byid={c.field_id:c for c in target}
        with tempfile.TemporaryDirectory() as tmp:
            for f in files:
                old=self.cat.columns(tid,f.schema_id)
                self.ensure_document(tid,f.schema_id)
                path=Path(tmp)/"verify.parquet";self.engine.objects.download_verified(f,path)
                pf=pq.ParquetFile(path)
                if not pf.schema_arrow.equals(arrow_schema(old,tid,f.schema_id),check_metadata=True):raise IntegrityError("File schema mismatch")
                for c in old:
                    dest=byid.get(c.field_id)
                    if not dest or c.logical_type==dest.logical_type:continue
                    if (c.logical_type,dest.logical_type) not in WIDEN:raise IntegrityError("Incompatible historical type")
                    if c.logical_type=="int64":
                        for batch in pf.iter_batches(columns=[c.physical_name],batch_size=8192):
                            mm=pc.min_max(batch.column(0)).as_py()
                            if mm["min"] is not None and (mm["min"]<-(2**53) or mm["max"]>2**53):raise ValueError("Integer widening would risk precision loss")
    @guarded(by_transaction=False)
    def evolve(self,tid,changes,key,expected_revision=None):
        tx=self.cat.begin(tid,"schema",key,changes,expected_revision=expected_revision)
        with self.conn.transaction(),self.cat._cur() as cur:
            t,row=self.tx._locked(cur,tx);state=self.tx._check(cur,tx,t,row)
        if state=="COMMITTED":return self.cat.get_commit(tx.id)
        if state!="OPEN":raise Conflict("Cannot evolve: "+state)
        base=self.cat.get_snapshot(tid,tx.base_snapshot_id)
        old=self.cat.columns(tid,base.schema_id);s=self.cat.get_schema(tid,base.schema_id)
        version=self.conn.execute("SELECT max(version)+1 FROM atlas.schema_versions WHERE table_id=%s",(tid,)).fetchone()[0]
        sid=uuid4();cols,next_id=apply_changes(old,changes,t.next_field_id,sid)
        self.ensure_document(tid,base.schema_id)
        files=self.engine.reconstruct_committed(tid,base.id)
        self._check_files(tid,files,cols)
        path,h,n=self._write_doc(tid,sid,version,cols)
        ms=self.cat.snapshot_manifests(tid,base.id)
        snapid=uuid4()
        p=Prepared(tx.id,tid,snapid,base.id,base.revision,base.revision+1,sid,f"tables/{tid}/snapshots/{snapid}.json","",0,base.row_count,len(files))
        size,sha=self.engine.docs.write(p.path,self.engine._snapshot(p,ms,"schema"))
        result=None
        with self.conn.transaction(),self.cat._cur() as cur:
            t,row=self.tx._locked(cur,tx);state=self.tx._check(cur,tx,t,row)
            if state=="OPEN":
                cur.execute("INSERT INTO atlas.schema_versions(id,table_id,version) VALUES (%s,%s,%s)",(sid,tid,version))
                cur.executemany("INSERT INTO atlas.columns(table_id,schema_id,field_id,name,logical_type,nullable,ordinal) VALUES (%s,%s,%s,%s,%s,%s,%s)",[(tid,sid,c.field_id,c.name,c.logical_type,c.nullable,c.ordinal) for c in cols])
                cur.execute("INSERT INTO atlas.schema_documents VALUES (%s,%s,%s,%s,%s)",(tid,sid,path,h,n))
                cur.execute("INSERT INTO atlas.snapshot_preparations(transaction_id,table_id,snapshot_id,parent_id,base_revision,revision,schema_id,path,sha256,bytes,row_count,file_count,operation) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'schema')",(tx.id,tid,snapid,base.id,base.revision,p.revision,sid,p.path,sha,size,p.row_count,p.file_count))
                if ms:cur.executemany("INSERT INTO atlas.prepared_manifests VALUES (%s,%s,%s,%s)",[(tid,tx.id,m.id,i) for i,m in enumerate(ms)])
                cur.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,%s,%s,%s,'schema',%s) RETURNING committed_at",(snapid,tid,p.revision,base.id,sid,p.row_count))
                at=cur.fetchone()["committed_at"]
                if ms:cur.executemany("INSERT INTO atlas.snapshot_manifests VALUES (%s,%s,%s,%s)",[(tid,snapid,m.id,i) for i,m in enumerate(ms)])
                cur.execute("INSERT INTO atlas.commit_records(transaction_id,table_id,snapshot_id,revision,committed_at) VALUES (%s,%s,%s,%s,%s) RETURNING *",(tx.id,tid,snapid,p.revision,at));result=record(CommitRecord,cur.fetchone())
                cur.execute("UPDATE atlas.tables SET revision=%s,current_snapshot_id=%s,current_schema_id=%s,next_field_id=%s WHERE id=%s AND revision=%s",(p.revision,snapid,sid,next_id,tid,base.revision))
                if cur.rowcount!=1:raise IntegrityError("Schema CAS failed")
                cur.execute("UPDATE atlas.transactions SET state='COMMITTED' WHERE id=%s AND state='OPEN' AND expires_at>clock_timestamp()",(tx.id,))
                if cur.rowcount!=1:raise Conflict("Schema transaction expired")
                self.cat._audit(cur,tid,"schema.commit",{"revision":p.revision,"schema_id":str(sid),"transaction_id":str(tx.id)})
        if result:return result
        if state=="COMMITTED":return self.cat.get_commit(tx.id)
        raise Conflict("Cannot evolve: "+state)
