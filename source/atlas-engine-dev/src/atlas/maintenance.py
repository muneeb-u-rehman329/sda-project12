"""Bounded ATF-1 compaction, restore, crash recovery and conservative orphan GC."""
from datetime import datetime,timezone,timedelta
from itertools import zip_longest
from pathlib import Path
from uuid import UUID,uuid4
import tempfile,re
import pyarrow.parquet as pq
from atlas.coordination import guarded,table_guard,Reader
from atlas.metadata import Conflict,record
from atlas.models import CommitRecord
from atlas.parquet_storage import ParquetStager,IntegrityError,arrow_schema
from atlas.schema import SchemaEngine,WIDEN
from atlas.snapshots import SnapshotEngine,Prepared,canonical,file_doc
from atlas.transactions import Transactions

class Maintenance:
    def __init__(self,cat,objects=None):
        self.cat=cat;self.conn=cat.conn;self.engine=SnapshotEngine(cat,objects)
        self.objects=self.engine.objects;self.tx=Transactions(cat,self.objects)
        self.schemas=SchemaEngine(cat,self.objects)
    def _rows(self,tid,files,target):
        """Yield logical rows in manifest/file order; one verified file at a time."""
        with tempfile.TemporaryDirectory(prefix="atlas-maint-") as tmp:
            path=Path(tmp)/"verified.parquet"
            for f in files:
                source=self.cat.columns(tid,f.schema_id)
                self.schemas.ensure_document(tid,f.schema_id)
                self.objects.download_verified(f,path)
                pf=pq.ParquetFile(path)
                if not pf.schema_arrow.equals(arrow_schema(source,tid,f.schema_id),check_metadata=True):raise IntegrityError("File schema mismatch")
                byid={c.field_id:c for c in source}
                width=max(len(source),len(target))
                bound=max(1,min(4096,4194304//(width*4112)))
                for batch in pf.iter_batches(batch_size=bound,use_threads=False):
                    for row in batch.to_pylist():
                        out={}
                        for c in target:
                            old=byid.get(c.field_id)
                            if old is None:
                                if not c.nullable:raise IntegrityError("Missing required field")
                                v=None
                            else:
                                v=row[old.physical_name]
                                if old.logical_type!=c.logical_type:
                                    pair=(old.logical_type,c.logical_type)
                                    if pair not in WIDEN:raise IntegrityError("Incompatible source type")
                                    if v is not None:
                                        if pair==("int64","double"):
                                            if abs(v)>2**53:raise IntegrityError("Precision loss")
                                            v=float(v)
                                        elif pair==("date","timestamp_utc"):
                                            v=datetime(v.year,v.month,v.day,tzinfo=timezone.utc)
                            out[c.name]=v
                        yield out
                path.unlink()
    def _equal(self,tid,old,new,cols,count):
        sentinel=object();n=0
        # Ordered equality is stronger than multiset equality, including duplicates and nulls.
        a=self._rows(tid,old,cols);b=self._rows(tid,new,cols)
        try:
            for left,right in zip_longest(a,b,fillvalue=sentinel):
                if left!=right:raise IntegrityError("Compaction changed logical rows")
                n+=1
        finally:a.close();b.close()
        if n!=count:raise IntegrityError("Compaction row count mismatch")
    def _check(self,tx):
        with self.conn.transaction(),self.cat._cur() as c:
            t,row=self.tx._locked(c,tx);state=self.tx._check(c,tx,t,row)
        return t,state
    def _publish(self,tx,base,target,files,manifests,operation):
        from atlas.models import Manifest
        from uuid import uuid4
        # For replacement, create fresh segmented manifests; restore reuses committed manifests.
        created=[]
        if manifests is None:
            groups=[];group=[];size=0
            for f in files:
                n=len(canonical(file_doc(f)))+1
                if group and (len(group)>=1000 or size+n>1024*1024-2048):
                    groups.append(group);group=[];size=0
                group.append(f);size+=n
            if group:groups.append(group)
            manifests=[]
            for group in groups:
                mid=uuid4();m=Manifest(mid,tx.table_id,f"tables/{tx.table_id}/manifests/{mid}.json","",0,len(group))
                n,h=self.engine.docs.write(m.path,self.engine._manifest(m,group))
                m=Manifest(mid,tx.table_id,m.path,h,n,len(group));manifests.append(m);created.append((m,group))
        sid=uuid4();tid=tx.table_id;rev=base.revision+1
        p=Prepared(tx.id,tid,sid,base.id,base.revision,rev,target.schema_id,f"tables/{tid}/snapshots/{sid}.json","",0,target.row_count,len(files))
        n,h=self.engine.docs.write(p.path,self.engine._snapshot(p,manifests,operation))
        result=None
        with self.conn.transaction(),self.cat._cur() as c:
            t,row=self.tx._locked(c,tx);state=self.tx._check(c,tx,t,row)
            expected="STAGED" if operation=="compact" else "OPEN"
            if state==expected:
                if operation=="compact":
                    batch,registered=self.engine._staged(tx)
                    if tuple(registered)!=tuple(files) or batch["schema_id"]!=target.schema_id:raise IntegrityError("Replacement staging changed")
                for m,group in created:
                    c.execute("INSERT INTO atlas.manifests(id,table_id,path,sha256,bytes,file_count) VALUES (%s,%s,%s,%s,%s,%s)",(m.id,m.table_id,m.path,m.sha256,m.bytes,m.file_count))
                    c.executemany("INSERT INTO atlas.manifest_files VALUES (%s,%s,%s,%s)",[(tid,m.id,f.id,i) for i,f in enumerate(group)])
                c.execute("INSERT INTO atlas.snapshot_preparations(transaction_id,table_id,snapshot_id,parent_id,base_revision,revision,schema_id,path,sha256,bytes,row_count,file_count,operation) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",(tx.id,tid,sid,base.id,base.revision,rev,target.schema_id,p.path,h,n,target.row_count,len(files),operation))
                links=[(tid,tx.id,m.id,i) for i,m in enumerate(manifests)]
                if links:c.executemany("INSERT INTO atlas.prepared_manifests VALUES (%s,%s,%s,%s)",links)
                c.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING committed_at",(sid,tid,rev,base.id,target.schema_id,operation,target.row_count))
                at=c.fetchone()["committed_at"]
                if links:c.executemany("INSERT INTO atlas.snapshot_manifests VALUES (%s,%s,%s,%s)",[(tid,sid,m.id,i) for i,m in enumerate(manifests)])
                c.execute("INSERT INTO atlas.commit_records(transaction_id,table_id,snapshot_id,revision,committed_at) VALUES (%s,%s,%s,%s,%s) RETURNING *",(tx.id,tid,sid,rev,at))
                result=record(CommitRecord,c.fetchone())
                c.execute("UPDATE atlas.tables SET revision=%s,current_snapshot_id=%s,current_schema_id=%s WHERE id=%s AND revision=%s AND current_snapshot_id=%s",(rev,sid,target.schema_id,tid,base.revision,base.id))
                if c.rowcount!=1:raise IntegrityError("Maintenance CAS failed")
                c.execute("UPDATE atlas.transactions SET state='COMMITTED' WHERE id=%s AND state=%s AND expires_at>clock_timestamp()",(tx.id,expected))
                if c.rowcount!=1:raise Conflict("Maintenance transaction expired")
                self.cat._audit(c,tid,operation+".commit",{"transaction_id":str(tx.id),"snapshot_id":str(sid),"source_snapshot_id":str(target.id),"rows":target.row_count,"files":len(files)})
        if result:return result
        if state=="COMMITTED":return self.cat.get_commit(tx.id)
        raise Conflict("Cannot publish maintenance: "+state)
    @guarded()
    def compact(self,tid,key,expected_revision=None,file_rows=250000):
        if type(file_rows) is not int or not 1<=file_rows<=250000:raise ValueError("Invalid file bound")
        tx=self.cat.begin(tid,"compact",key,{"file_rows":file_rows},expected_revision=expected_revision)
        t,state=self._check(tx)
        if state=="COMMITTED":return self.cat.get_commit(tx.id)
        if state not in ("OPEN","STAGED"):raise Conflict("Cannot compact: "+state)
        base=self.cat.get_snapshot(tid,tx.base_snapshot_id)
        old=self.engine.reconstruct_committed(tid,base.id)
        if not 2<=len(old)<=128 or sum(f.bytes for f in old)>128*1024*1024:raise Conflict("Compaction requires 2–128 files within 128 MiB")
        cols=self.cat.columns(tid,base.schema_id);self.schemas.ensure_document(tid,base.schema_id)
        if state=="OPEN":
            rs=self._rows(tid,old,cols)
            try:new=ParquetStager(self.cat,self.objects,maintenance=True).stage(tx.id,rs,file_rows=file_rows).files
            finally:rs.close()
        else:new=tuple(self.engine._staged(tx)[1])
        if len(new)>=len(old):raise Conflict("Compaction did not reduce file count")
        self._equal(tid,old,new,cols,base.row_count)
        return self._publish(tx,base,base,new,None,"compact")
    @guarded()
    def restore(self,tid,snapshot_id,key,expected_revision=None):
        target=self.cat.get_snapshot(tid,snapshot_id)
        tx=self.cat.begin(tid,"restore",key,{"snapshot_id":str(target.id)},expected_revision=expected_revision)
        t,state=self._check(tx)
        if state=="COMMITTED":return self.cat.get_commit(tx.id)
        if state!="OPEN":raise Conflict("Cannot restore: "+state)
        base=self.cat.get_snapshot(tid,tx.base_snapshot_id)
        files=self.engine.reconstruct_committed(tid,target.id)
        cols=self.cat.columns(tid,target.schema_id);self.schemas.ensure_document(tid,target.schema_id)
        # Fully validate historical data and count before publication.
        if len(files)>128 or sum(f.bytes for f in files)>128*1024*1024:raise Conflict("Restore exceeds verification budget")
        if sum(1 for _ in self._rows(tid,files,cols))!=target.row_count:raise IntegrityError("Restore count mismatch")
        return self._publish(tx,base,target,files,self.cat.snapshot_manifests(tid,target.id),"restore")
    def recover(self,txid):
        tx=self.cat.get_transaction(txid);tid=tx.table_id
        # Exclusive fence proves no cooperative operation is active before marking interrupted writes.
        with table_guard(self.conn,tid,exclusive=True):
            tx=self.tx.expire(txid)
            if tx.state=="COMMITTED":return self.cat.get_commit(txid)
            with self.conn.transaction(),self.cat._cur() as c:
                t,row=self.tx._locked(c,tx)
                c.execute("SELECT state FROM atlas.storage_batches WHERE transaction_id=%s",(txid,))
                b=c.fetchone()
                if b and b["state"]=="WRITING":
                    c.execute("UPDATE atlas.storage_batches SET state='FAILED',finished_at=clock_timestamp() WHERE transaction_id=%s AND state='WRITING'",(txid,))
                    if row["state"]=="OPEN":self.tx._transition(c,tx,"ABORTED")
            return self.cat.get_transaction(txid)
    def reconcile(self,tid,*,delete=False,grace_seconds=3600):
        """Retain every registered object, including historical/failed/staged references.
        Only unregistered canonical objects are deletion candidates. No snapshot expiration.
        Destructive execution forbidden outside disposable DB + test bucket.
        """
        self.cat.get_table(tid)
        disposable=self.conn.info.dbname.startswith("atlas_test_") and self.objects.bucket.startswith("atlas-storage-test-")
        if type(grace_seconds) is not int or grace_seconds<0 or (grace_seconds<3600 and not disposable):raise ValueError("Invalid grace")
        if delete and not disposable:raise Conflict("Destructive GC is test-only")
        prefix=f"tables/{tid}/"
        uid=r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
        valid=re.compile(re.escape(prefix)+rf"(?:data/{uid}\.parquet|(?:schemas|manifests|snapshots)/{uid}\.json)$")
        with table_guard(self.conn,tid,exclusive=True):
            if self.conn.execute("SELECT 1 FROM atlas.reader_leases WHERE table_id=%s AND expires_at>clock_timestamp() LIMIT 1",(tid,)).fetchone():raise Conflict("Active reader lease")
            registered=set()
            for table in ("data_files","manifests","snapshot_preparations","schema_documents"):
                registered.update(r[0] for r in self.conn.execute("SELECT path FROM atlas."+table+" WHERE table_id=%s",(tid,)))
            # Preserve deterministic initial schema key even before first backfill.
            registered.update(f"{prefix}schemas/{r[0]}.json" for r in self.conn.execute("SELECT id FROM atlas.schema_versions WHERE table_id=%s",(tid,)))
            terminal_files=self.conn.execute("""SELECT count(*) FROM atlas.staged_files sf JOIN atlas.transactions x ON x.id=sf.transaction_id WHERE sf.table_id=%s AND x.state IN ('ABORTED','CONFLICTED','EXPIRED') AND NOT EXISTS(SELECT 1 FROM atlas.manifest_files mf JOIN atlas.snapshot_manifests sm ON sm.manifest_id=mf.manifest_id WHERE mf.file_id=sf.file_id)""",(tid,)).fetchone()[0]
            found={};unknown=[];deleted=[];candidates=[]
            self.objects.ensure()
            paginator=self.objects.client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=self.objects.bucket,Prefix=prefix):
                for obj in page.get("Contents",[]):
                    key=obj["Key"]
                    if key in registered:continue
                    if not valid.fullmatch(key):unknown.append(key);continue
                    found[key]=obj
                    if len(found)+len(unknown)>10000:raise Conflict("Reconciliation inventory limit")
            for key,obj in found.items():
                prior=self.conn.execute("SELECT etag,bytes,first_seen FROM atlas.orphan_observations WHERE table_id=%s AND path=%s",(tid,key)).fetchone()
                etag=obj["ETag"];size=obj["Size"]
                if not prior or prior[:2]!=(etag,size):
                    self.conn.execute("INSERT INTO atlas.orphan_observations(table_id,path,etag,bytes) VALUES (%s,%s,%s,%s) ON CONFLICT(table_id,path) DO UPDATE SET etag=EXCLUDED.etag,bytes=EXCLUDED.bytes,first_seen=clock_timestamp()",(tid,key,etag,size))
                    continue
                now=self.conn.execute("SELECT clock_timestamp()").fetchone()[0]
                if (now-prior[2]).total_seconds()<grace_seconds or (now-obj["LastModified"]).total_seconds()<grace_seconds:continue
                candidates.append(key)
                if delete:
                    # Durable intent before external side effect; never automatically reuse an old intent.
                    self.conn.execute("INSERT INTO atlas.gc_events VALUES (%s,%s,%s,'INTENT',clock_timestamp())",(uuid4(),tid,key))
                    head=self.objects.client.head_object(Bucket=self.objects.bucket,Key=key)
                    if (head["ETag"],head["ContentLength"])!=(etag,size):continue
                    # Reconfirm live catalog session before deleting a never-registered key.
                    self.conn.execute("SELECT 1")
                    self.objects.client.delete_object(Bucket=self.objects.bucket,Key=key)
                    self.conn.execute("INSERT INTO atlas.gc_events VALUES (%s,%s,%s,'DELETED',clock_timestamp())",(uuid4(),tid,key))
                    deleted.append(key)
            for key, in self.conn.execute("SELECT path FROM atlas.orphan_observations WHERE table_id=%s",(tid,)).fetchall():
                if key not in found or key in deleted:self.conn.execute("DELETE FROM atlas.orphan_observations WHERE table_id=%s AND path=%s",(tid,key))
            return {"registered":len(registered),"terminal_staged_files_retained":terminal_files,"unregistered":len(found),"unknown":unknown,"eligible":candidates,"deleted":deleted}
