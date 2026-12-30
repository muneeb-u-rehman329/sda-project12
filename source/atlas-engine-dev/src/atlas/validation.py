"""03E validation-only execution. No ATF transaction creation or publication."""
import hashlib,json,math,re,tempfile,time as clock
from contextlib import contextmanager
from datetime import date,datetime,time,timezone,timedelta
from decimal import Decimal,InvalidOperation
from pathlib import Path
from uuid import UUID,uuid5
from atlas.inference import Inference,INT,FLOAT,DATE,STAMP
from atlas.readers import SourceReader,ParseError
from atlas.parquet_storage import Objects,IntegrityError,validate_value,InvalidRow
from atlas.metadata import Conflict,NotFound
from atlas.ingestion import QUARANTINE_BUCKET

FILE_BYTES=1024*1024
FILE_ROWS=4096
class RowError(ValueError):
    def __init__(self,code,field_id=None):self.code=code;self.field_id=field_id
class QuotaError(RuntimeError):pass

def convert(v,col,fmt):
    t=col.logical_type
    if v is None:
        if not col.nullable:raise RowError("REQUIRED",col.field_id)
        return None
    try:
        if fmt=="csv" and isinstance(v,str) and t!="utf8":
            if t=="int64" and INT.fullmatch(v) and len(v)<=20:v=int(v)
            elif t=="double" and (INT.fullmatch(v) or FLOAT.fullmatch(v)):
                if len(v)>128:raise RowError("PRECISION",col.field_id)
                v=Decimal(v)
            elif t=="boolean" and v in ("true","false"):v=v=="true"
            elif t=="date" and DATE.fullmatch(v):v=date.fromisoformat(v)
            elif t=="timestamp_utc" and STAMP.fullmatch(v):v=datetime.fromisoformat(v.replace("Z","+00:00"))
            elif t=="timestamp_utc" and DATE.fullmatch(v):v=datetime.combine(date.fromisoformat(v),time(),timezone.utc)
            else:raise RowError("TYPE",col.field_id)
        if t=="double":
            if type(v) is int and abs(v)>2**53:raise RowError("PRECISION",col.field_id)
            if isinstance(v,Decimal):
                x=float(v)
                if not math.isfinite(x) or Decimal(str(x))!=v or (v==0 and v.is_signed()!=(math.copysign(1,x)<0)):raise RowError("PRECISION",col.field_id)
                v=x
        if t=="timestamp_utc" and type(v) is date:v=datetime.combine(v,time(),timezone.utc)
        if t=="utf8" and isinstance(v,str) and "\x00" in v:raise RowError("TYPE",col.field_id)
        return validate_value(v,col)[0]
    except RowError:raise
    except (InvalidRow,ValueError,OverflowError,InvalidOperation):raise RowError("TYPE",col.field_id) from None

class Converter:
    def __init__(self,columns,mapping,fmt):
        self.columns=columns;self.byid={x.field_id:x for x in columns};self.mapping={x["source"]:x["field_id"] for x in mapping};self.fmt=fmt
        if len(self.mapping)!=len(mapping) or len(set(self.mapping.values()))!=len(mapping) or any(i not in self.byid for i in self.mapping.values()):raise ValueError("Invalid mapping")
    def row(self,row):
        if set(row)-self.mapping.keys():raise RowError("UNEXPECTED_FIELD")
        out={x.name:None for x in self.columns}
        for name,id in self.mapping.items():
            col=self.byid[id];out[col.name]=convert(row.get(name),col,self.fmt)
        for col in self.columns:
            if not col.nullable and out[col.name] is None:raise RowError("REQUIRED",col.field_id)
        return out

class Validation:
    def __init__(self,gateway,objects=None):
        self.g=gateway;self.cat=gateway.cat;self.conn=self.cat.conn;self.owner=self.cat.owner
        self.o=objects or Objects(bucket=QUARANTINE_BUCKET)
        test=self.conn.info.dbname.startswith("atlas_test_")
        if (test and not re.fullmatch("atlas-ingest-test-quarantine-[a-f0-9]{12}",self.o.bucket)) or (not test and self.o.bucket!=QUARANTINE_BUCKET):raise ValueError("Quarantine bucket scope")
    def _get(self,jid,aid):
        with self.cat._cur() as c:
            c.execute("""SELECT j.*,a.id attempt_id,a.state attempt_state,a.transaction_id,p.mode,p.max_error_bps,p.max_rejected_rows,s.bytes source_bytes FROM ingestion.jobs j JOIN ingestion.attempts a ON a.job_id=j.id JOIN ingestion.validation_policies p ON p.id=j.policy_id JOIN ingestion.sources s ON s.id=j.source_id WHERE j.id=%s AND a.id=%s AND j.owner_subject=%s""",(jid,aid,self.owner));r=c.fetchone()
            if not r:raise NotFound("Validation attempt not found")
            return r
    @contextmanager
    def _lock(self,jid):
        k="atlas-validation:"+str(jid)
        if not self.conn.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))",(k,)).fetchone()[0]:raise Conflict("Validation busy")
        try:yield
        finally:self.conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))",(k,))
    def result(self,jid,aid):
        self._get(jid,aid)
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.validation_results WHERE attempt_id=%s AND owner_subject=%s",(aid,self.owner));return c.fetchone()
    def _active(self,jid,aid):
        j=self._get(jid,aid)
        if j["state"]!="RUNNING" or j["attempt_state"]!="RUNNING" or j["transaction_id"] is not None or j["cancel_requested"]:raise Conflict("Validation attempt inactive")
        return j
    def _files(self,jid,aid):
        self._get(jid,aid)
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.quarantine_files WHERE job_id=%s AND attempt_id=%s AND owner_subject=%s ORDER BY ordinal",(jid,aid,self.owner));return c.fetchall()
    def _verify(self,path,size,sha):
        # Quarantine files <=1 MiB; verify all bytes before exposing any error.
        from botocore.exceptions import ClientError
        try:r=self.o.client.get_object(Bucket=self.o.bucket,Key=path)
        except ClientError as e:raise IntegrityError("Quarantine object missing") from e
        body=r["Body"]
        try:
            if r["ContentLength"]!=size or size>FILE_BYTES:raise IntegrityError("Quarantine length mismatch")
            b=body.read(size+1)
            if len(b)!=size or hashlib.sha256(b).hexdigest()!=sha:raise IntegrityError("Quarantine checksum mismatch")
            return b
        finally:body.close()
    def _flush(self,j,ordinal,data,count,worker_guard=None):
        if ordinal>=1024:raise QuotaError("File count")
        aid=j["attempt_id"];jid=j["id"];id=uuid5(aid,"quarantine:"+str(ordinal));path=f"jobs/{jid}/attempts/{aid}/{id}.jsonl";sha=hashlib.sha256(data).hexdigest()
        prior=next((f for f in self._files(jid,aid) if f["ordinal"]==ordinal),None)
        if prior:
            if (prior["id"],prior["path"],prior["sha256"],prior["bytes"],prior["rejected_rows"])!=(id,path,sha,len(data),count):raise IntegrityError("Quarantine replay mismatch")
            self._verify(path,len(data),sha);return
        used=self.conn.execute("SELECT coalesce(sum(bytes),0) FROM ingestion.quarantine_files WHERE job_id=%s",(jid,)).fetchone()[0]
        if used+len(data)>j["quarantine_budget"]:raise QuotaError("Quarantine reservation exceeded")
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"errors";p.write_bytes(data)
            try:self.o.put_once(path,p)
            except Conflict:pass
        self._verify(path,len(data),sha)
        self._active(jid,aid)
        with self.conn.transaction():
            if worker_guard:worker_guard()
            self.conn.execute("INSERT INTO ingestion.quarantine_files(id,owner_subject,job_id,attempt_id,ordinal,path,sha256,bytes,rejected_rows) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",(id,self.owner,jid,aid,ordinal,path,sha,len(data),count))
    def errors(self,jid,aid,*,offset=0,limit=100):
        if type(offset) is not int or not 0<=offset<=1_000_000 or type(limit) is not int or not 1<=limit<=1000:raise ValueError("Invalid error page")
        out=[];skip=offset
        for f in self._files(jid,aid):
            if skip>=f["rejected_rows"]:skip-=f["rejected_rows"];continue
            b=self._verify(f["path"],f["bytes"],f["sha256"]);rows=[json.loads(x) for x in b.splitlines()]
            if len(rows)!=f["rejected_rows"]:raise IntegrityError("Quarantine row count mismatch")
            out.extend(rows[skip:skip+limit-len(out)]);skip=0
            if len(out)>=limit:break
        return out
    def run(self,jid,aid,approval_id,*,on_valid=None,worker_guard=None,checkpoint=None):
        jid,aid,approval_id=map(lambda x:UUID(str(x)),(jid,aid,approval_id))
        self._get(jid,aid)
        managed=self.conn.execute("SELECT 1 FROM ingestion.job_control WHERE job_id=%s",(jid,)).fetchone()
        if managed and (worker_guard is None or checkpoint is None):raise Conflict("Managed attempt requires worker fence")
        with self._lock(jid):
            if worker_guard:
                with self.conn.transaction():worker_guard()
            prior=self.result(jid,aid)
            if prior:
                if prior["approval_id"]!=approval_id:raise Conflict("Different approval")
                if on_valid is not None:raise Conflict("Completed attempt cannot replay sink")
                files=self._files(jid,aid)
                if sum(f["rejected_rows"] for f in files)!=prior["quarantined_rows"]:raise IntegrityError("Quarantine accounting mismatch")
                for f in files:self._verify(f["path"],f["bytes"],f["sha256"])
                return prior
            j=self._active(jid,aid);inf=Inference(self.g);a=inf.require_current(approval_id)
            if any(a[k]!=j[k] for k in ("source_id","proposal_id","table_id","schema_id","base_snapshot_id","base_revision")):raise Conflict("Approval does not match job")
            p=inf.get(a["proposal_id"]);fmt=p["options"]["format"];cols=self.cat.columns(j["table_id"],j["schema_id"])
            conv=Converter(cols,a["mapping"],fmt)
            valid=bad=ordinal=count=0;buf=bytearray();complete=False;code="NONE";outcome="ACCEPTED"
            def flush():
                nonlocal ordinal,count
                if count:self._flush(j,ordinal,bytes(buf),count,worker_guard);ordinal+=1;count=0;buf.clear()
            it=SourceReader(self.g).rows(j["source_id"],delimiter=p["options"]["delimiter"],exact_numbers=True)
            last_tick=clock.monotonic()
            try:
                for row in it:
                    if (valid+bad)%4096==0 or (checkpoint and clock.monotonic()-last_tick>=2):
                        self._active(jid,aid)
                        if checkpoint:checkpoint(valid,bad);last_tick=clock.monotonic()
                    try:r=conv.row(row)
                    except RowError as e:
                        bad+=1
                        if j["mode"]=="strict":code="STRICT";outcome="REJECTED";break
                        line=(json.dumps({"row":valid+bad,"code":e.code,"field_id":e.field_id},separators=(",",":"))+"\n").encode()
                        if len(buf)+len(line)>FILE_BYTES or count>=FILE_ROWS:flush()
                        buf.extend(line);count+=1
                        if bad>j["max_rejected_rows"]:code="REJECT_LIMIT";outcome="REJECTED";break
                    else:
                        valid+=1
                        if on_valid:on_valid(r)
                else:
                    complete=True
                    if not valid:code="NO_VALID_ROWS";outcome="REJECTED"
                    elif j["mode"]=="threshold" and bad*10000>(valid+bad)*j["max_error_bps"]:code="THRESHOLD";outcome="REJECTED"
                flush()
            except ParseError:code="STRUCTURE";outcome="FAILED";complete=False
            except IntegrityError:code="INTEGRITY";outcome="FAILED";complete=False
            except QuotaError:code="QUOTA";outcome="FAILED";complete=False
            finally:it.close()
            # Failed partial scans may retain registered error evidence, not a success receipt.
            files=self._files(jid,aid);quarantined=sum(f["rejected_rows"] for f in files)
            if quarantined>bad or (outcome=="ACCEPTED" and (len(files)!=ordinal or quarantined!=bad)):raise IntegrityError("Quarantine accounting mismatch")
            with self.conn.transaction(),self.cat._cur() as c:
                c.execute("SELECT id FROM ingestion.jobs WHERE id=%s FOR UPDATE",(jid,))
                if worker_guard:worker_guard()
                self._active(jid,aid)
                t=self.cat._table(c,j["table_id"],True)
                if (t.revision,t.current_schema_id,t.current_snapshot_id)!=(j["base_revision"],j["schema_id"],j["base_snapshot_id"]):raise Conflict("Target changed during validation")
                c.execute("INSERT INTO ingestion.progress(owner_subject,job_id,attempt_id,bytes_read,processed_rows,valid_rows,rejected_rows) VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT(attempt_id) DO UPDATE SET bytes_read=excluded.bytes_read,processed_rows=excluded.processed_rows,valid_rows=excluded.valid_rows,rejected_rows=excluded.rejected_rows,updated_at=clock_timestamp()",(self.owner,jid,aid,j["source_bytes"] if complete else 0,valid+bad,valid,bad))
                c.execute("INSERT INTO ingestion.validation_results(attempt_id,owner_subject,job_id,approval_id,outcome,complete,processed_rows,valid_rows,rejected_rows,quarantined_rows,error_code) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",(aid,self.owner,jid,approval_id,outcome,complete,valid+bad,valid,bad,quarantined,code))
                return c.fetchone()
