"""03G explicit private publication of a durable validated job.
One global cooperative publication slot; no automatic publication by validation worker.
"""
import time
from contextlib import contextmanager
from uuid import UUID,uuid4
from dataclasses import dataclass
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.jobs import Jobs,LeaseLost,Cancelled
from atlas.uploads import UploadGateway
from atlas.validation import Validation,Converter,RowError
from atlas.inference import Inference
from atlas.readers import SourceReader
from atlas.parquet_storage import Objects,ParquetStager,IntegrityError
from atlas.transactions import Transactions

SLOT=470310
@dataclass(frozen=True)
class PublicationFence:
    id:UUID;job_id:UUID;attempt_id:UUID;transaction_id:UUID;fence:UUID;generation:int

class Publisher:
    def __init__(self,cat,source=None,quarantine=None,warehouse=None,*,lease_seconds=45):
        self.cat=cat;self.conn=cat.conn;self.owner=cat.owner
        self.g=UploadGateway(cat,source);self.v=Validation(self.g,quarantine)
        self.w=warehouse or Objects()
        test=self.conn.info.dbname.startswith("atlas_test_")
        if (test and not self.w.bucket.startswith("atlas-storage-test-")) or (not test and self.w.bucket!="atlas-warehouse"):raise ValueError("Warehouse scope")
        if type(lease_seconds) is not int or not 1<=lease_seconds<=45 or (not test and lease_seconds!=45):raise ValueError("Invalid lease")
        self.lease_seconds=lease_seconds;self.tx=Transactions(cat,self.w)
    @contextmanager
    def slot(self):
        if not self.conn.execute("SELECT pg_try_advisory_lock(%s)",(SLOT,)).fetchone()[0]:raise Conflict("Publication slot busy")
        try:yield
        finally:
            if not self.conn.closed:self.conn.execute("SELECT pg_advisory_unlock(%s)",(SLOT,))
    def receipt(self,jid):
        with self.cat._cur() as c:
            c.execute("SELECT 1 FROM ingestion.jobs WHERE id=%s AND owner_subject=%s",(jid,self.owner))
            if not c.fetchone():raise NotFound("Job not found")
            c.execute("SELECT r.*,x.snapshot_id,x.revision FROM ingestion.receipts r JOIN atlas.commit_records x ON x.transaction_id=r.transaction_id WHERE r.job_id=%s AND r.owner_subject=%s",(jid,self.owner));return c.fetchone()
    def _job(self,c,jid,lock=False):
        c.execute("SELECT j.*,k.approval_id FROM ingestion.jobs j JOIN ingestion.job_control k ON k.job_id=j.id WHERE j.id=%s AND j.owner_subject=%s"+(" FOR UPDATE OF j" if lock else ""),(jid,self.owner))
        j=c.fetchone()
        if not j:raise NotFound("Job not found")
        return j
    def _abort_active(self,jid):
        # Caller owns publication slot. Never delete staged objects or committed data.
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.publication_runs WHERE job_id=%s AND owner_subject=%s AND state='ACTIVE'",(jid,self.owner));p=c.fetchone()
        if p:
            tx=self.cat.get_transaction(p["transaction_id"])
            if tx.state=="COMMITTED":raise IntegrityError("Committed publication lacks receipt")
            self.tx.abort(tx.id)
            self.conn.execute("UPDATE ingestion.publication_runs SET state='ABORTED' WHERE id=%s AND state='ACTIVE'",(p["id"],))
    def _reserve(self,jid):
        # Reclaim only after prior process/session is gone and DB lease expires.
        with self.cat._cur() as c:
            j=self._job(c,jid)
            c.execute("SELECT *,expires_at>clock_timestamp() AS live FROM ingestion.publication_runs WHERE job_id=%s AND state='ACTIVE'",(jid,));old=c.fetchone()
        if old:
            if old["live"]:raise Conflict("Prior publication lease still live")
            self._abort_active(jid)
        with self.conn.transaction(),self.cat._cur() as c:
            # Table then job is the commit lock order.
            t=self.cat._table(c,j["table_id"],True);j=self._job(c,jid,True)
            if j["state"]!="VALIDATED" or j["cancel_requested"]:raise Conflict("Job not eligible for publication")
            if (t.revision,t.current_snapshot_id,t.current_schema_id)!=(j["base_revision"],j["base_snapshot_id"],j["schema_id"]):raise Conflict("Stale target revision")
            c.execute("SELECT a.id FROM ingestion.attempts a JOIN ingestion.validation_results v ON v.attempt_id=a.id WHERE a.job_id=%s AND a.state='VALIDATED' AND a.transaction_id IS NULL AND v.outcome='ACCEPTED' AND v.complete AND v.approval_id=%s",(jid,j["approval_id"]));a=c.fetchone()
            if not a:raise Conflict("Validated attempt required")
            c.execute("SELECT coalesce(max(generation),0)+1 AS n FROM ingestion.publication_runs WHERE job_id=%s",(jid,));n=c.fetchone()["n"]
            if n>4:raise Conflict("Publication retry budget exhausted")
            tx=self.cat.begin(t.id,"append","ingestion:"+str(jid)+":"+str(n),{"job":str(jid),"attempt":str(a["id"]),"approval":str(j["approval_id"])},ttl_seconds=900,expected_revision=j["base_revision"])
            id=uuid4();f=uuid4()
            c.execute("INSERT INTO ingestion.publication_runs(id,owner_subject,job_id,attempt_id,transaction_id,generation,fence,expires_at) VALUES (%s,%s,%s,%s,%s,%s,%s,statement_timestamp()+%s*interval '1 second')",(id,self.owner,jid,a["id"],tx.id,n,f,self.lease_seconds))
            return PublicationFence(id,jid,a["id"],tx.id,f,n),j
    def guard(self,p,*,renew=False):
        with self.cat._cur() as c:
            j=self._job(c,p.job_id,True)
            c.execute("SELECT *,expires_at>clock_timestamp() AS live FROM ingestion.publication_runs WHERE id=%s AND owner_subject=%s FOR UPDATE",(p.id,self.owner));r=c.fetchone()
            if not r or not r["live"] or r["state"]!="ACTIVE" or (r["job_id"],r["attempt_id"],r["transaction_id"],r["fence"],r["generation"])!=(p.job_id,p.attempt_id,p.transaction_id,p.fence,p.generation):raise LeaseLost("Publication fence lost")
            if j["cancel_requested"] or j["state"]=="CANCELLED":raise Cancelled("Publication cancelled")
            if j["state"]!="VALIDATED":raise Conflict("Publication job inactive")
            if renew:c.execute("UPDATE ingestion.publication_runs SET expires_at=statement_timestamp()+%s*interval '1 second' WHERE id=%s",(self.lease_seconds,p.id))
            return j
    def _rows(self,p,j):
        inf=Inference(self.g);a=inf.require_current(j["approval_id"]);proposal=inf.get(a["proposal_id"])
        v=self.v.result(p.job_id,p.attempt_id)
        if not v or v["outcome"]!="ACCEPTED" or not v["complete"] or v["approval_id"]!=a["id"]:raise IntegrityError("Validation result unavailable")
        if any(a[k]!=j[k] for k in ("source_id","proposal_id","table_id","schema_id","base_snapshot_id","base_revision")):raise IntegrityError("Approval scope changed")
        conv=Converter(self.cat.columns(j["table_id"],j["schema_id"]),a["mapping"],proposal["options"]["format"])
        # Stream verified error pages, compare each exact rejected ordinal and code.
        def errors():
            for f in self.v._files(p.job_id,p.attempt_id):
                import json
                rows=[json.loads(x) for x in self.v._verify(f["path"],f["bytes"],f["sha256"]).splitlines()]
                if len(rows)!=f["rejected_rows"]:raise IntegrityError("Quarantine count changed")
                yield from rows
        err=iter(errors());valid=bad=0;last=time.monotonic()
        it=SourceReader(self.g).rows(j["source_id"],delimiter=proposal["options"]["delimiter"],exact_numbers=True)
        try:
            for row in it:
                if (valid+bad)%4096==0:
                    with self.conn.transaction():self.guard(p,renew=time.monotonic()-last>=min(10,self.lease_seconds/3))
                    if time.monotonic()-last>=min(10,self.lease_seconds/3):last=time.monotonic()
                try:r=conv.row(row)
                except RowError as e:
                    bad+=1
                    if next(err,None)!={"row":valid+bad,"code":e.code,"field_id":e.field_id}:raise IntegrityError("Rejected record changed")
                else:
                    valid+=1;yield r
            if next(err,None) is not None or (valid,bad,valid+bad)!=(v["valid_rows"],v["rejected_rows"],v["processed_rows"]):raise IntegrityError("Reprocessed counts changed")
        finally:it.close()
    def _atomic(self,p,cur,result):
        j=self.guard(p)
        cur.execute("SELECT * FROM ingestion.validation_results WHERE attempt_id=%s AND approval_id=%s",(p.attempt_id,j["approval_id"]));v=cur.fetchone()
        if not v or v["outcome"]!="ACCEPTED" or not v["complete"]:raise IntegrityError("Validation result missing")
        cur.execute("SELECT row_count FROM atlas.storage_batches WHERE transaction_id=%s AND state='READY'",(p.transaction_id,));b=cur.fetchone()
        if not b or b["row_count"]!=v["valid_rows"]:raise IntegrityError("Staging count mismatch")
        cur.execute("UPDATE ingestion.attempts SET state='STAGED',transaction_id=%s WHERE id=%s AND state='VALIDATED' AND transaction_id IS NULL",(p.transaction_id,p.attempt_id))
        if cur.rowcount!=1:raise Conflict("Attempt changed")
        cur.execute("UPDATE ingestion.jobs SET state='STAGED' WHERE id=%s",(p.job_id,))
        cur.execute("UPDATE ingestion.attempts SET state='COMMITTING' WHERE id=%s",(p.attempt_id,))
        cur.execute("UPDATE ingestion.jobs SET state='COMMITTING' WHERE id=%s",(p.job_id,))
        cur.execute("INSERT INTO ingestion.receipts(owner_subject,job_id,attempt_id,transaction_id,accepted_rows,rejected_rows) VALUES (%s,%s,%s,%s,%s,%s)",(self.owner,p.job_id,p.attempt_id,p.transaction_id,v["valid_rows"],v["rejected_rows"]))
        cur.execute("UPDATE ingestion.attempts SET state='SUCCEEDED' WHERE id=%s",(p.attempt_id,))
        cur.execute("UPDATE ingestion.jobs SET state='SUCCEEDED' WHERE id=%s",(p.job_id,))
        cur.execute("UPDATE ingestion.publication_runs SET state='COMMITTED' WHERE id=%s AND fence=%s AND expires_at>clock_timestamp() AND state='ACTIVE'",(p.id,p.fence))
        if cur.rowcount!=1:raise LeaseLost("Publication expired before receipt")
    def publish(self,jid):
        jid=UUID(str(jid))
        prior=self.receipt(jid)
        if prior:return prior
        with self.slot():
            prior=self.receipt(jid)
            if prior:return prior
            p,j=self._reserve(jid)
            try:
                rows=self._rows(p,j)
                try:ParquetStager(self.cat,self.w).stage(p.transaction_id,rows)
                finally:rows.close()
                with self.conn.transaction():self.guard(p,renew=True)
                self.tx.snapshots.prepare(p.transaction_id)
                with self.conn.transaction():self.guard(p,renew=True)
                self.tx.commit(p.transaction_id,atomic_hook=lambda cur,result:self._atomic(p,cur,result))
                r=self.receipt(jid)
                if not r:raise IntegrityError("Receipt missing")
                return r
            except Exception:
                # Never compensate a successful commit. If DB unavailable, lease recovery handles it.
                if self.receipt(jid):return self.receipt(jid)
                self._abort_active(jid)
                raise
