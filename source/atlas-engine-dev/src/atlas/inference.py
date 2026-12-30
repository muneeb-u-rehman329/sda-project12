"""Conservative sample inference and explicit immutable mapping approval."""
import json,re,math
from datetime import date,datetime,timezone
from uuid import UUID,uuid4
from psycopg.types.json import Jsonb
from atlas.metadata import Conflict,NotFound,canonical_hash
from atlas.models import LogicalType
from atlas.readers import SourceReader,MAX_COLUMNS
MAX_SAMPLE_ROWS=10000
MAX_SAMPLE_BYTES=4194304
TYPES={x.value for x in LogicalType}
INT=re.compile(r"-?(?:0|[1-9][0-9]*)\Z")
LEADING=re.compile(r"[+-]?0[0-9]+\Z")
FLOAT=re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+(?:[eE][+-]?[0-9]+)?|[eE][+-]?[0-9]+)\Z")
DATE=re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\Z")
STAMP=re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)\Z")
def classify(v,text):
    if v is None:return "null",None
    if type(v) is bool:return "boolean",None
    if type(v) is int:return "int64",("wide_integer" if abs(v)>2**53 else None)
    if type(v) is float:return "double",None
    if isinstance(v,datetime):return "timestamp_utc",None
    if isinstance(v,date):return "date",None
    if not isinstance(v,str):raise ValueError("Unsupported sampled value")
    if not text:return "utf8",None
    if not v:return "utf8","empty_string"
    if LEADING.fullmatch(v):return "utf8","leading_zero"
    if v in ("true","false"):return "boolean","text_coercion"
    if INT.fullmatch(v):
        if len(v)>20:return "utf8","int64_overflow"
        n=int(v)
        if not -(2**63)<=n<2**63:return "utf8","int64_overflow"
        return "int64","wide_integer" if abs(n)>2**53 else "text_coercion"
    if FLOAT.fullmatch(v):
        # Floating lexical values can lose decimal precision; require explicit approval.
        return ("double","decimal_precision") if math.isfinite(float(v)) else ("utf8","nonfinite")
    if DATE.fullmatch(v):
        try:date.fromisoformat(v);return "date","text_coercion"
        except ValueError:return "utf8","invalid_date"
    if STAMP.fullmatch(v):
        try:datetime.fromisoformat(v.replace("Z","+00:00"));return "timestamp_utc","text_coercion"
        except ValueError:return "utf8","invalid_timestamp"
    return "utf8",None
def sample(rows,fmt,max_rows=MAX_SAMPLE_ROWS,max_bytes=MAX_SAMPLE_BYTES):
    if type(max_rows) is not int or not 1<=max_rows<=MAX_SAMPLE_ROWS or type(max_bytes) is not int or not 1<=max_bytes<=MAX_SAMPLE_BYTES:raise ValueError("Invalid sample bounds")
    fields={};n=used=0;truncated=False
    for row in rows:
        # Canonical decoded sample bytes, not physical source byte offsets.
        cost=len(json.dumps(row,ensure_ascii=False,separators=(",",":"),allow_nan=False,default=lambda v:v.isoformat()).encode())
        if n>=max_rows or used+cost>max_bytes:truncated=True;break
        if len(set(fields)|set(row))>MAX_COLUMNS:raise ValueError("Too many sampled columns")
        n+=1;used+=cost
        for name,v in row.items():
            f=fields.setdefault(name,{"seen":0,"nulls":0,"types":set(),"warnings":set()});f["seen"]+=1
            kind,w=classify(v,fmt=="csv")
            if kind=="null":f["nulls"]+=1
            else:f["types"].add(kind)
            if w:f["warnings"].add(w)
    if not n or not fields:raise ValueError("No sample records within budget")
    out=[]
    for name,f in fields.items():
        ts=f["types"];warn=f["warnings"];missing=n-f["seen"]
        if missing:warn.add("missing_field")
        if not ts:kind="utf8";warn.add("all_null")
        elif len(ts)==1:kind=next(iter(ts))
        elif ts=={"int64","double"} and "wide_integer" not in warn:kind="double";warn.add("mixed_numeric")
        else:kind="utf8";warn.add("mixed_types")
        # Identifier-looking CSV headers default to text, not numeric coercion.
        if fmt=="csv" and re.search(r"(?:^|_)(?:id|phone|postal|zip|code|account)(?:$|_)",name.lower()) and kind!="utf8":
            kind="utf8";warn.add("identifier_text")
        out.append({"name":name,"type":kind,"nullable":bool(f["nulls"] or missing),"nulls":f["nulls"],"missing":missing,"observed_types":sorted(ts),"warnings":sorted(warn)})
    return out,n,used,truncated

class Inference:
    def __init__(self,gateway):self.g=gateway;self.cat=gateway.cat;self.conn=self.cat.conn;self.owner=self.cat.owner
    def _key(self,k):
        if not isinstance(k,str) or not 1<=len(k)<=128 or "\x00" in k:raise ValueError("Invalid request key")
        return k
    def _source(self,sid):
        with self.cat._cur() as c:
            c.execute("SELECT s.*,u.format FROM ingestion.sources s JOIN ingestion.upload_sessions u ON u.id=s.upload_id WHERE s.id=%s AND s.owner_subject=%s",(sid,self.owner));r=c.fetchone()
            if not r:raise NotFound("Source not found")
            return r
    def get(self,pid):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.schema_proposals WHERE id=%s AND owner_subject=%s",(pid,self.owner));r=c.fetchone()
            if not r:raise NotFound("Proposal not found")
            return r
    def propose(self,sid,key,*,delimiter=",",max_rows=MAX_SAMPLE_ROWS,max_bytes=MAX_SAMPLE_BYTES):
        sid=UUID(str(sid));self._key(key)
        if delimiter not in (",",";","\t","|") or type(max_rows) is not int or not 1<=max_rows<=MAX_SAMPLE_ROWS or type(max_bytes) is not int or not 1<=max_bytes<=MAX_SAMPLE_BYTES:raise ValueError("Invalid preview options")
        source=self._source(sid);opts={"delimiter":delimiter,"max_rows":max_rows,"max_bytes":max_bytes}
        def existing(c):
            c.execute("SELECT * FROM ingestion.schema_proposals WHERE owner_subject=%s AND request_key=%s",(self.owner,key));r=c.fetchone()
            if r and (r["source_id"]!=sid or any(r["options"].get(k)!=v for k,v in opts.items())):raise Conflict("Changed preview request")
            return r
        with self.cat._cur() as c:
            r=existing(c)
            if r:return r
        # Verify complete bytes separately even for partial preview. Sample is not full validation.
        self.g.finalize(source["upload_id"])
        it=SourceReader(self.g).rows(sid,delimiter=delimiter)
        try:fields,n,b,truncated=sample(it,source["format"],max_rows,max_bytes)
        finally:it.close()
        with self.conn.transaction(),self.cat._cur() as c:
            c.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",("atlas-proposal:"+self.owner+":"+key,))
            r=existing(c)
            if r:return r
            c.execute("INSERT INTO ingestion.schema_proposals(id,owner_subject,source_id,fields,sampled_rows,sampled_bytes,request_key,options) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",(uuid4(),self.owner,sid,Jsonb(fields),n,b,key,Jsonb(dict(opts,truncated=truncated,format=source["format"],source_sha256=source["sha256"]))))
            return c.fetchone()
    def get_approval(self,id):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.schema_approvals WHERE id=%s AND owner_subject=%s",(id,self.owner));r=c.fetchone()
            if not r:raise NotFound("Approval not found")
            return r
    def approve(self,pid,tid,revision,mapping,key,*,confirm=False,allow_risk=False):
        if confirm is not True or type(allow_risk) is not bool:raise ValueError("Explicit approval required")
        self._key(key);pid=UUID(str(pid));tid=UUID(str(tid))
        if type(revision) is not int or revision<0 or not isinstance(mapping,dict) or not 1<=len(mapping)<=32 or any(not isinstance(k,str) or type(v) is not int or v<1 for k,v in mapping.items()) or len(set(mapping.values()))!=len(mapping):raise ValueError("Invalid field mapping")
        h=canonical_hash({"proposal":str(pid),"table":str(tid),"revision":revision,"mapping":mapping,"allow_risk":allow_risk})
        with self.conn.transaction(),self.cat._cur() as c:
            c.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",("atlas-approval:"+self.owner+":"+key,))
            c.execute("SELECT * FROM ingestion.schema_approvals WHERE owner_subject=%s AND request_key=%s",(self.owner,key));r=c.fetchone()
            if r:
                if r["request_hash"]!=h:raise Conflict("Changed approval request")
                return r
            p=self.get(pid);t=self.cat._table(c,tid,True)
            if t.revision!=revision:raise Conflict("Stale target revision")
            columns=self.cat.columns(tid,t.current_schema_id);byid={x.field_id:x for x in columns};byname={f["name"]:f for f in p["fields"]}
            if set(mapping)!=set(byname):raise ValueError("Every sampled source field must be mapped")
            if any(not x.nullable and x.field_id not in mapping.values() for x in columns):raise ValueError("Required target unmapped")
            result=[]
            for name,id in sorted(mapping.items()):
                f=byname[name];col=byid.get(id)
                if not col:raise ValueError("Unknown target field")
                src=f["type"];dst=col.logical_type;warnings=set(f.get("warnings",[]))
                if src!=dst:
                    if "all_null" in warnings and col.nullable:warnings.add("null_only_sample")
                    elif src=="utf8" and "identifier_text" in warnings and f.get("observed_types")==[dst]:warnings.add("explicit_identifier_conversion")
                    elif src=="int64" and dst=="double" and "wide_integer" not in warnings:warnings.add("numeric_widening")
                    elif src=="date" and dst=="timestamp_utc":warnings.add("date_widening")
                    else:raise ValueError("Incompatible source and target types")
                if f["nullable"] and not col.nullable:raise ValueError("Sample contains null or missing required field")
                if warnings and not allow_risk:raise ValueError("Explicit inference risk acknowledgement required")
                result.append({"source":name,"field_id":id,"type":dst,"warnings":sorted(warnings)})
            c.execute("INSERT INTO ingestion.schema_approvals(id,owner_subject,proposal_id,source_id,table_id,schema_id,base_snapshot_id,base_revision,request_key,request_hash,mapping) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",(uuid4(),self.owner,pid,p["source_id"],tid,t.current_schema_id,t.current_snapshot_id,revision,key,h,Jsonb(result)))
            return c.fetchone()
    def require_current(self,id):
        r=self.get_approval(id);t=self.cat.get_table(r["table_id"])
        if (t.revision,t.current_schema_id,t.current_snapshot_id)!=(r["base_revision"],r["schema_id"],r["base_snapshot_id"]):raise Conflict("Approval is stale")
        return r
