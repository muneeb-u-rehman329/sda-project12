"""Durable validation-only queue. Trusted internal worker, never publishes ATF."""
from dataclasses import dataclass
from uuid import UUID,uuid4
from atlas.metadata import Catalog,Conflict,NotFound,canonical_hash
from atlas.uploads import UploadGateway
from atlas.validation import Validation
from atlas.parquet_storage import Objects,IntegrityError
from botocore.exceptions import EndpointConnectionError,ReadTimeoutError,ConnectTimeoutError,ConnectionClosedError
import time
TERMINAL=("FAILED","CANCELLED","CONFLICTED","SUCCEEDED")
QUEUE_LOCK=470309
class LeaseLost(Conflict):pass
class Cancelled(Conflict):pass
@dataclass(frozen=True)
class Claim:
    job_id:UUID;attempt_id:UUID;owner:str;approval_id:UUID;worker:str;generation:int;fence:UUID

class Jobs:
    def __init__(self,conn,*,lease_seconds=45):
        if not conn.autocommit:raise ValueError("Autocommit required")
        if type(lease_seconds) is not int or not 1<=lease_seconds<=45 or (lease_seconds!=45 and not conn.info.dbname.startswith("atlas_test_")):raise ValueError("Invalid lease configuration")
        self.conn=conn;self.lease_seconds=lease_seconds
    def _cur(self):
        from psycopg.rows import dict_row
        return self.conn.cursor(row_factory=dict_row)
    def submit(self,owner,approval_id,key,*,mode="strict",bps=0,max_bad=0,budget=67108864):
        if not isinstance(key,str) or not 1<=len(key)<=128 or "\x00" in key:raise ValueError("Invalid job key")
        if mode not in ("strict","quarantine","threshold") or any(type(x) is not int for x in (bps,max_bad,budget)) or not 0<=bps<=10000 or not 0<=max_bad<=1000000 or not 0<=budget<=67108864 or (mode=="strict" and (bps or max_bad)):raise ValueError("Invalid policy")
        aid=UUID(str(approval_id));cat=Catalog(self.conn,owner)
        h=canonical_hash({"approval":str(aid),"mode":mode,"bps":bps,"max_bad":max_bad,"budget":budget})
        with self.conn.transaction(),self._cur() as c:
            c.execute("SELECT pg_advisory_xact_lock(%s)",(QUEUE_LOCK,))
            c.execute("SELECT * FROM ingestion.schema_approvals WHERE id=%s AND owner_subject=%s",(aid,owner));a=c.fetchone()
            if not a:raise NotFound("Approval not found")
            c.execute("SELECT * FROM ingestion.jobs WHERE owner_subject=%s AND table_id=%s AND idempotency_key=%s",(owner,a["table_id"],key));old=c.fetchone()
            if old:
                if old["request_hash"]!=h:raise Conflict("Changed job request")
                return old
            t=cat._table(c,a["table_id"],True)
            if (t.revision,t.current_schema_id,t.current_snapshot_id)!=(a["base_revision"],a["schema_id"],a["base_snapshot_id"]):raise Conflict("Stale approval")
            p=uuid4();j=uuid4()
            c.execute("INSERT INTO ingestion.validation_policies VALUES (%s,%s,%s,%s,%s)",(p,owner,mode,bps,max_bad))
            c.execute("INSERT INTO ingestion.jobs(id,owner_subject,table_id,source_id,policy_id,proposal_id,base_revision,base_snapshot_id,schema_id,idempotency_key,request_hash,quarantine_budget) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",(j,owner,a["table_id"],a["source_id"],p,a["proposal_id"],a["base_revision"],a["base_snapshot_id"],a["schema_id"],key,h,budget));r=c.fetchone()
            c.execute("INSERT INTO ingestion.job_control(job_id,owner_subject,approval_id) VALUES (%s,%s,%s)",(j,owner,aid))
            for m in a["mapping"]:
                c.execute("INSERT INTO ingestion.column_mappings VALUES (%s,%s,%s,%s,%s,%s)",(owner,j,a["table_id"],a["schema_id"],m["source"],m["field_id"]))
            return r
    def status(self,owner,jid):
        with self.conn.transaction(),self._cur() as c:
            self.conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            c.execute("SELECT j.*,k.approval_id,k.not_before,k.last_error FROM ingestion.jobs j JOIN ingestion.job_control k ON k.job_id=j.id WHERE j.id=%s AND j.owner_subject=%s",(jid,owner));j=c.fetchone()
            if not j:raise NotFound("Job not found")
            c.execute("SELECT a.id,a.ordinal,a.state,p.processed_rows,p.valid_rows,p.rejected_rows,p.bytes_read,r.outcome,r.complete,r.quarantined_rows,r.error_code FROM ingestion.attempts a LEFT JOIN ingestion.progress p ON p.attempt_id=a.id LEFT JOIN ingestion.validation_results r ON r.attempt_id=a.id WHERE a.job_id=%s ORDER BY a.ordinal",(jid,));j["attempts"]=c.fetchall()
            return j
    def _terminal(self,c,jid,aid,state,error,queue=False,delay=0):
        if aid:c.execute("UPDATE ingestion.attempts SET state=%s WHERE id=%s",(state,aid))
        c.execute("UPDATE ingestion.jobs SET state=%s WHERE id=%s",("QUEUED" if queue else state,jid))
        c.execute("UPDATE ingestion.job_control SET last_error=%s,not_before=clock_timestamp()+%s*interval '1 second' WHERE job_id=%s",(error,delay,jid))
    def cancel(self,owner,jid):
        with self.conn.transaction(),self._cur() as c:
            c.execute("SELECT j.* FROM ingestion.jobs j JOIN ingestion.job_control k ON k.job_id=j.id WHERE j.id=%s AND j.owner_subject=%s FOR UPDATE OF j",(jid,owner));j=c.fetchone()
            if not j:raise NotFound("Job not found")
            if j["state"] not in TERMINAL:
                if j["state"] not in ("QUEUED","RUNNING","VALIDATED"):raise Conflict("Publication stage not supported")
                c.execute("UPDATE ingestion.jobs SET cancel_requested=true WHERE id=%s",(jid,))
                if j["state"] in ("QUEUED","VALIDATED"):
                    c.execute("SELECT id FROM ingestion.attempts WHERE job_id=%s AND state='VALIDATED'",(jid,));a=c.fetchone()
                    self._terminal(c,jid,a["id"] if a else None,"CANCELLED","CANCELLED")
        return self.status(owner,jid)
    def _current(self,c,j):
        t=Catalog(self.conn,j["owner_subject"])._table(c,j["table_id"],True)
        return (t.revision,t.current_schema_id,t.current_snapshot_id)==(j["base_revision"],j["schema_id"],j["base_snapshot_id"])
    def _lease(self,c,j,a,worker,old):
        f=uuid4();generation=old["generation"]+1 if old else 1
        if old:
            c.execute("UPDATE ingestion.worker_leases SET attempt_id=%s,worker_id=%s,generation=%s,fence=%s,heartbeat_at=statement_timestamp(),expires_at=statement_timestamp()+%s*interval '1 second' WHERE job_id=%s",(a,worker,generation,f,self.lease_seconds,j["id"]))
        else:
            c.execute("INSERT INTO ingestion.worker_leases VALUES (%s,%s,%s,%s,%s,%s,statement_timestamp(),statement_timestamp()+%s*interval '1 second')",(j["owner_subject"],j["id"],a,worker,generation,f,self.lease_seconds))
        return Claim(j["id"],a,j["owner_subject"],j["approval_id"],worker,generation,f)
    def claim(self,worker):
        if not isinstance(worker,str) or not 1<=len(worker)<=128:raise ValueError("Invalid worker")
        with self.conn.transaction(),self._cur() as c:
            c.execute("SELECT pg_advisory_xact_lock(%s)",(QUEUE_LOCK,))
            # Recover expired running attempts first. A durable result is re-adopted
            # with a fresh fence and reverified by the validator before completion.
            c.execute("""SELECT j.*,k.approval_id,l.attempt_id,l.generation,l.expires_at,a.ordinal,
                 EXISTS(SELECT 1 FROM ingestion.validation_results r WHERE r.attempt_id=l.attempt_id) has_result
                 FROM ingestion.jobs j JOIN ingestion.job_control k ON k.job_id=j.id JOIN ingestion.worker_leases l ON l.job_id=j.id JOIN ingestion.attempts a ON a.id=l.attempt_id
                 WHERE j.state='RUNNING' AND l.expires_at<=clock_timestamp() ORDER BY j.created_at,j.id FOR UPDATE OF j,l SKIP LOCKED LIMIT 128""")
            expired=c.fetchall()
            for j in expired:
                aid=j["attempt_id"]
                if j["cancel_requested"]:self._terminal(c,j["id"],aid,"CANCELLED","CANCELLED");continue
                if not self._current(c,j):self._terminal(c,j["id"],aid,"CONFLICTED","STALE");continue
                if j["has_result"]:return self._lease(c,j,aid,worker,j)
                self._terminal(c,j["id"],aid,"FAILED","LEASE_EXPIRED",queue=j["ordinal"]<4)
            # Only one managed RUNNING job globally on this shared dev host.
            c.execute("SELECT 1 FROM ingestion.jobs j JOIN ingestion.job_control k ON k.job_id=j.id WHERE j.state='RUNNING' LIMIT 1")
            if c.fetchone():return None
            c.execute("""SELECT j.*,k.approval_id FROM ingestion.jobs j JOIN ingestion.job_control k ON k.job_id=j.id
              WHERE j.state='QUEUED' AND NOT j.cancel_requested AND k.not_before<=clock_timestamp()
              AND NOT EXISTS(SELECT 1 FROM ingestion.jobs x WHERE x.table_id=j.table_id AND x.state IN ('RUNNING','VALIDATED','STAGED','COMMITTING'))
              AND NOT EXISTS(SELECT 1 FROM ingestion.worker_leases l WHERE l.job_id=j.id AND l.expires_at>clock_timestamp())
              ORDER BY j.created_at,j.id FOR UPDATE OF j SKIP LOCKED LIMIT 128""")
            for j in c.fetchall():
                if not self._current(c,j):self._terminal(c,j["id"],None,"CONFLICTED","STALE");continue
                c.execute("SELECT coalesce(max(ordinal),0)+1 AS n FROM ingestion.attempts WHERE job_id=%s",(j["id"],));n=c.fetchone()["n"]
                if n>4:self._terminal(c,j["id"],None,"FAILED","LEASE_EXPIRED");continue
                a=uuid4()
                c.execute("UPDATE ingestion.jobs SET state='RUNNING' WHERE id=%s",(j["id"],))
                c.execute("INSERT INTO ingestion.attempts(id,owner_subject,job_id,ordinal) VALUES (%s,%s,%s,%s)",(a,j["owner_subject"],j["id"],n))
                c.execute("SELECT * FROM ingestion.worker_leases WHERE job_id=%s FOR UPDATE",(j["id"],));old=c.fetchone()
                return self._lease(c,j,a,worker,old)
            return None
    def guard(self,claim,*,allow_cancel=False):
        # Must be called within transaction for mutations; lock job then lease.
        with self._cur() as c:
            c.execute("SELECT * FROM ingestion.jobs WHERE id=%s AND owner_subject=%s FOR UPDATE",(claim.job_id,claim.owner));j=c.fetchone()
            c.execute("SELECT *,expires_at>clock_timestamp() AS live FROM ingestion.worker_leases WHERE job_id=%s FOR UPDATE",(claim.job_id,));l=c.fetchone()
            if not j or j["state"]!="RUNNING" or not l or not l["live"] or (l["attempt_id"],l["worker_id"],l["generation"],l["fence"])!=(claim.attempt_id,claim.worker,claim.generation,claim.fence):raise LeaseLost("Worker lease lost")
            c.execute("SELECT 1 FROM ingestion.attempts a JOIN ingestion.job_control k ON k.job_id=a.job_id WHERE a.id=%s AND a.job_id=%s AND a.owner_subject=%s AND a.state='RUNNING' AND a.transaction_id IS NULL AND k.approval_id=%s",(claim.attempt_id,claim.job_id,claim.owner,claim.approval_id))
            if not c.fetchone():raise LeaseLost("Attempt scope changed")
            if j["cancel_requested"] and not allow_cancel:raise Cancelled("Cancellation requested")
            return j
    def heartbeat(self,claim):
        with self.conn.transaction():
            self.guard(claim)
            self.conn.execute("UPDATE ingestion.worker_leases SET heartbeat_at=statement_timestamp(),expires_at=statement_timestamp()+%s*interval '1 second' WHERE job_id=%s",(self.lease_seconds,claim.job_id))
    def checkpoint(self,claim,valid,bad):
        with self.conn.transaction():
            self.guard(claim)
            self.conn.execute("""INSERT INTO ingestion.progress(owner_subject,job_id,attempt_id,processed_rows,valid_rows,rejected_rows) VALUES (%s,%s,%s,%s,%s,%s)
                ON CONFLICT(attempt_id) DO UPDATE SET processed_rows=excluded.processed_rows,valid_rows=excluded.valid_rows,rejected_rows=excluded.rejected_rows,updated_at=clock_timestamp()""",(claim.owner,claim.job_id,claim.attempt_id,valid+bad,valid,bad))
    def finish(self,claim,result=None,error=None):
        with self.conn.transaction(),self._cur() as c:
            j=self.guard(claim,allow_cancel=True)
            if j["cancel_requested"]:state,reason="CANCELLED","CANCELLED"
            elif not self._current(c,j):state,reason="CONFLICTED","STALE"
            elif error:state,reason="FAILED",error
            else:
                c.execute("SELECT * FROM ingestion.validation_results WHERE attempt_id=%s AND approval_id=%s",(claim.attempt_id,claim.approval_id));r=c.fetchone()
                if not r or r!=result:raise Conflict("Durable result required")
                state,reason=("VALIDATED","NONE") if r["outcome"]=="ACCEPTED" else ("FAILED","VALIDATION")
            c.execute("SELECT ordinal FROM ingestion.attempts WHERE id=%s",(claim.attempt_id,));n=c.fetchone()["ordinal"]
            c.execute("SELECT greatest(0,ceil(extract(epoch FROM expires_at-clock_timestamp()))) AS wait FROM ingestion.worker_leases WHERE job_id=%s",(claim.job_id,));wait=int(c.fetchone()["wait"])
            retry=reason=="TRANSIENT" and n<4
            self._terminal(c,claim.job_id,claim.attempt_id,state,reason,queue=retry,delay=wait+min(2**n,8) if retry else 0)
        return self.status(claim.owner,claim.job_id)
    def execute(self,claim,source=None,quarantine=None,*,on_valid=None):
        cat=Catalog(self.conn,claim.owner);g=UploadGateway(cat,source);v=Validation(g,quarantine)
        last=time.monotonic()
        def guard():
            self.guard(claim)
        def tick(valid,bad):
            nonlocal last
            self.checkpoint(claim,valid,bad)
            if time.monotonic()-last>=min(10,self.lease_seconds/3):self.heartbeat(claim);last=time.monotonic()
        try:
            self.heartbeat(claim)
            r=v.run(claim.job_id,claim.attempt_id,claim.approval_id,on_valid=on_valid,worker_guard=guard,checkpoint=tick)
            return self.finish(claim,r)
        except LeaseLost:raise
        except Cancelled:return self.finish(claim,error="CANCELLED")
        except (EndpointConnectionError,ReadTimeoutError,ConnectTimeoutError,ConnectionClosedError):
            return self.finish(claim,error="TRANSIENT")
        except Conflict as e:
            return self.finish(claim,error="TRANSIENT" if "busy" in str(e).lower() else "INTERNAL")
        except IntegrityError:
            return self.finish(claim,error="VALIDATION")
        # Database disconnection or unknown crash: leave durable state for expiry recovery.
