"""Bounded structured queries over a pinned, verified ATF-1 snapshot.
No user SQL, URLs, file names, SQL identifiers or arbitrary functions are accepted.
GC remains disabled; future GC must coordinate with reader leases.
"""
import json,math,tempfile,threading,time
from atlas.coordination import guarded,Reader
from dataclasses import dataclass
from datetime import datetime,timezone
from pathlib import Path
from uuid import UUID
import duckdb
import pyarrow.parquet as pq
from atlas.metadata import NotFound,record
from atlas.models import Snapshot
from atlas.parquet_storage import IntegrityError,validate_value,arrow_schema
from atlas.snapshots import SnapshotEngine
from atlas.schema import SchemaEngine,WIDEN

MAX_FILES=128
MAX_SCAN_BYTES=256*1024*1024
MAX_RESULT_BYTES=1024*1024
MAX_LIMIT=1000
MAX_OFFSET=1000000
MAX_COLUMNS=32
MAX_FILTERS=32
SLOTS=threading.BoundedSemaphore(2)
SQL_TYPES={"boolean":"BOOLEAN","int64":"BIGINT","double":"DOUBLE","utf8":"VARCHAR","date":"DATE","timestamp_utc":"TIMESTAMPTZ"}
OPS={"eq":"=","ne":"<>","gt":">","gte":">=","lt":"<","lte":"<="}
AGGS={"count":"COUNT","sum":"SUM","avg":"AVG","min":"MIN","max":"MAX","count_distinct":"COUNT"}
class QueryLimit(RuntimeError):pass
class QueryTimeout(RuntimeError):pass
class PolicyDenied(PermissionError):pass
class ErasureBlocked(PermissionError):pass

def shape(value,allowed,required=()):
    if not isinstance(value,dict) or set(value)-set(allowed) or not set(required)<=set(value):
        raise ValueError("Invalid query specification")
    return value

def sequence(x,maxlen):
    if not isinstance(x,list) or len(x)>maxlen:raise ValueError("Invalid list or list limit")
    return x

def integer(x,lo,hi):
    if type(x) is not int or not lo<=x<=hi:raise ValueError("Invalid integer bound")
    return x

def pick(columns,name):
    if not isinstance(name,str) or name not in columns:raise ValueError("Unknown column")
    return columns[name]

def literal(value,c):
    if value is None:raise ValueError("Use is_null or not_null")
    # ISO inputs supported for date/time, then use the same strict ATF-1 validator.
    if c.logical_type=="date" and isinstance(value,str):
        from datetime import date
        value=date.fromisoformat(value)
    if c.logical_type=="timestamp_utc" and isinstance(value,str):
        value=datetime.fromisoformat(value.replace("Z","+00:00"))
    return validate_value(value,c)[0]

@dataclass(frozen=True)
class Plan:
    sql:str
    args:tuple
    labels:tuple
    limit:int
    offset:int

def compile_query(spec,columns,paths,source_schemas=None):
    shape(spec,("select","filters","group_by","aggregates","sort","limit","offset"))
    cols={c.name:c for c in columns}
    if not cols:raise IntegrityError("Empty table schema")
    limit=integer(spec.get("limit",100),1,MAX_LIMIT);offset=integer(spec.get("offset",0),0,MAX_OFFSET)
    groups=sequence(spec.get("group_by",[]),MAX_COLUMNS)
    aggs=sequence(spec.get("aggregates",[]),MAX_COLUMNS)
    projections=sequence(spec.get("select",list(cols) if not aggs and not groups else []),MAX_COLUMNS)
    if (groups or aggs) and projections:raise ValueError("Use group_by for aggregate projections")
    if groups and not aggs:raise ValueError("Grouping requires aggregates")
    labels=[];expr=[];group_sql=[]
    def add(label,expression):
        if not isinstance(label,str) or not 1<=len(label)<=128 or "\x00" in label or label in labels:raise ValueError("Invalid or duplicate result label")
        expr.append(expression+" AS q_"+str(len(labels)));labels.append(label)
    for name in groups or projections:
        c=pick(cols,name);add(name,c.physical_name)
        if groups:group_sql.append(c.physical_name)
    for a in aggs:
        shape(a,("op","column","alias"),("op","alias"))
        op=a["op"]
        if not isinstance(op,str) or op not in AGGS:raise ValueError("Unknown aggregate")
        name=a.get("column")
        if name is None:
            if op!="count":raise ValueError("Aggregate requires column")
            expression="COUNT(*)"
        else:
            c=pick(cols,name)
            if op in ("sum","avg") and c.logical_type not in ("int64","double"):raise ValueError("Numeric column required")
            expression=AGGS[op]+"("+("DISTINCT " if op=="count_distinct" else "")+c.physical_name+")"
        add(a["alias"],expression)
    if not expr or len(expr)>MAX_COLUMNS:raise ValueError("Invalid result projection")
    args=[]
    if paths and source_schemas is not None:
        branches=[]
        for source_path,old in zip(paths,source_schemas):
            old_ids={c.field_id:c for c in old};project=[]
            for c in columns:
                prior=old_ids.get(c.field_id)
                if prior is None:
                    if not c.nullable:raise IntegrityError("Missing required historical field")
                    e="CAST(NULL AS "+SQL_TYPES[c.logical_type]+")"
                elif prior.logical_type==c.logical_type:e=c.physical_name
                elif (prior.logical_type,c.logical_type)==("date","timestamp_utc"):e="make_timestamptz(epoch_us(CAST("+c.physical_name+" AS TIMESTAMP)))"
                elif (prior.logical_type,c.logical_type) in WIDEN:e="CAST("+c.physical_name+" AS "+SQL_TYPES[c.logical_type]+")"
                else:raise IntegrityError("Incompatible historical field type")
                project.append(e+" AS "+c.physical_name)
            branches.append("SELECT "+",".join(project)+" FROM read_parquet(?)");args.append(source_path)
        source="("+" UNION ALL ".join(branches)+") AS evolved_snapshot"
    elif paths:
        source="read_parquet(?)";args.append(list(paths))
    else:
        source="(SELECT "+",".join("CAST(NULL AS "+SQL_TYPES[c.logical_type]+") AS "+c.physical_name for c in columns)+" WHERE FALSE) AS empty_snapshot"
    conditions=[]
    for f in sequence(spec.get("filters",[]),MAX_FILTERS):
        shape(f,("column","op","value"),("column","op"))
        c=pick(cols,f["column"]);op=f["op"]
        if not isinstance(op,str):raise ValueError("Invalid operator")
        if op in ("is_null","not_null"):
            if "value" in f:raise ValueError("Null test takes no value")
            conditions.append(c.physical_name+(" IS NULL" if op=="is_null" else " IS NOT NULL"))
        elif op=="in":
            vals=sequence(f.get("value"),64)
            if not vals:raise ValueError("Empty IN filter")
            conditions.append(c.physical_name+" IN ("+",".join("?" for _ in vals)+")")
            args.extend(literal(v,c) for v in vals)
        elif op in OPS:
            conditions.append(c.physical_name+" "+OPS[op]+" ?");args.append(literal(f.get("value"),c))
        else:raise ValueError("Unsupported filter")
    ordering=[];used=set()
    for s in sequence(spec.get("sort",[]),MAX_COLUMNS):
        shape(s,("column","direction"),("column",))
        name=s["column"];direction=s.get("direction","asc")
        if not isinstance(name,str) or name not in labels or direction not in ("asc","desc") or name in used:raise ValueError("Invalid sort")
        ordering.append("q_"+str(labels.index(name))+" "+direction.upper()+" NULLS LAST");used.add(name)
    # Stable logical pagination within the same snapshot. Identical projected rows are indistinguishable.
    ordering.extend("q_"+str(i)+" ASC NULLS LAST" for i,n in enumerate(labels) if n not in used)
    sql="SELECT "+",".join(expr)+" FROM "+source
    if conditions:sql+=" WHERE "+" AND ".join(conditions)
    if group_sql:sql+=" GROUP BY "+",".join(group_sql)
    sql+=" ORDER BY "+",".join(ordering)+" LIMIT ? OFFSET ?"
    args.extend((limit+1,offset))
    return Plan(sql,tuple(args),tuple(labels),limit,offset)

def resolve_snapshot(cat,tid,*,snapshot_id=None,revision=None,as_of=None):
    cat.get_table(tid)
    if sum(v is not None for v in (snapshot_id,revision,as_of))>1:raise ValueError("Select one historical selector")
    if snapshot_id is not None:
        return cat.get_snapshot(tid,UUID(str(snapshot_id)))
    if revision is None and as_of is None:return cat.get_snapshot(tid)
    with cat._cur() as c:
        if revision is not None:
            integer(revision,0,2**63-1)
            c.execute("SELECT * FROM atlas.snapshots WHERE table_id=%s AND revision=%s",(tid,revision))
        else:
            if isinstance(as_of,str):as_of=datetime.fromisoformat(as_of.replace("Z","+00:00"))
            if not isinstance(as_of,datetime) or as_of.utcoffset() is None:raise ValueError("Timezone-aware as_of required")
            c.execute("SELECT * FROM atlas.snapshots WHERE table_id=%s AND committed_at<=%s ORDER BY committed_at DESC,revision DESC LIMIT 1",(tid,as_of))
        return record(Snapshot,c.fetchone())

def open_query_connection(tmp):
    q=duckdb.connect(config={"threads":"1","memory_limit":"128MB","temp_directory":tmp,
        "max_temp_directory_size":"32MB","autoload_known_extensions":"false","autoinstall_known_extensions":"false","allow_unsigned_extensions":"false"})
    try:
        q.execute("SET allowed_directories = ?",[[tmp]])
        q.execute("SET enable_external_access = false")
        q.execute("SET lock_configuration = true")
        return q
    except BaseException:
        q.close();raise

class QueryEngine:
    def __init__(self,catalog,objects=None):
        self.cat=catalog;self.engine=SnapshotEngine(catalog,objects)
    def _governance(self,tid,columns,spec,principal):
        with self.cat._cur() as c:
            c.execute("""SELECT 1 FROM atlas.erasure_table_blocks b JOIN atlas.erasure_requests r ON r.id=b.request_id
                WHERE b.owner_subject=%s AND b.table_id=%s AND r.state<>'VERIFIED' LIMIT 1""",(self.cat.owner,tid))
            if c.fetchone():
                self.cat._audit(c,tid,"query.blocked.erasure",{"principal":principal})
                raise ErasureBlocked("Table access is suspended while a privacy erasure request awaits verified physical purge")
            c.execute("SELECT field_id,action FROM atlas.column_policies WHERE owner_subject=%s AND table_id=%s AND principal=%s AND enabled",(self.cat.owner,tid,principal))
            actions={r["field_id"]:r["action"] for r in c.fetchall()}
        by_name={c.name:c for c in columns}
        direct=spec.get("select",list(by_name) if not spec.get("aggregates") and not spec.get("group_by") else [])
        if not isinstance(direct,list):raise ValueError("Invalid projection")
        touched=set(direct)
        touched.update(f.get("column") for f in spec.get("filters",[]) if isinstance(f,dict))
        touched.update(spec.get("group_by",[]))
        touched.update(s.get("column") for s in spec.get("sort",[]) if isinstance(s,dict))
        touched.update(a.get("column") for a in spec.get("aggregates",[]) if isinstance(a,dict))
        output_actions={}
        for name in touched:
            col=by_name.get(name)
            if col and col.field_id in actions:
                action=actions[col.field_id]
                if action=="deny":
                    with self.cat._cur() as c:self.cat._audit(c,tid,"query.denied.policy",{"principal":principal,"field_id":col.field_id})
                    raise PolicyDenied("Query references a denied column")
                if name not in direct or name not in spec.get("select",direct):
                    with self.cat._cur() as c:self.cat._audit(c,tid,"query.denied.mask_side_channel",{"principal":principal,"field_id":col.field_id})
                    raise PolicyDenied("Masked columns cannot be used for filters, sorting, grouping or aggregates")
                output_actions[name]=action
        return output_actions
    @guarded(by_transaction=False)
    def execute(self,tid,spec,*,snapshot_id=None,revision=None,as_of=None,timeout=15,principal=None):
        if type(timeout) not in (int,float) or not math.isfinite(timeout) or not 0<timeout<=30:raise ValueError("Invalid timeout")
        if not SLOTS.acquire(blocking=False):raise QueryLimit("Query capacity reached")
        lease=None
        start=time.monotonic()
        def remaining():
            r=timeout-(time.monotonic()-start)
            if r<=0:raise QueryTimeout("Query deadline exceeded")
            return r
        try:
            snap=resolve_snapshot(self.cat,tid,snapshot_id=snapshot_id,revision=revision,as_of=as_of)
            columns=self.cat.columns(tid,snap.schema_id)
            compile_query(spec,columns,[])
            output_actions=self._governance(tid,columns,spec,principal or self.cat.owner)
            candidate=Reader(self.cat,tid,snap.id);candidate.__enter__();lease=candidate
            files=self.engine.reconstruct_committed(tid,snap.id)
            size=sum(f.bytes for f in files)
            if len(files)>MAX_FILES or size>MAX_SCAN_BYTES:raise QueryLimit("Snapshot exceeds verified query scan budget")
            schemas=SchemaEngine(self.cat,self.engine.objects)
            schemas.ensure_document(tid,snap.schema_id)
            remaining()
            with tempfile.TemporaryDirectory(prefix="atlas-query-") as tmp:
                paths=[]
                source_schemas=[];cache={snap.schema_id:columns}
                for i,f in enumerate(files):
                    remaining();p=Path(tmp)/f"{i}.parquet"
                    self.engine.objects.download_verified(f,p)
                    if f.schema_id not in cache:
                        schemas.ensure_document(tid,f.schema_id);cache[f.schema_id]=self.cat.columns(tid,f.schema_id)
                    old=cache[f.schema_id];source_schemas.append(old)
                    expected=arrow_schema(old,tid,f.schema_id)
                    actual=pq.ParquetFile(p).schema_arrow
                    if not actual.equals(expected,check_metadata=True):raise IntegrityError("Parquet field schema mismatch")
                    paths.append(str(p))
                plan=compile_query(spec,columns,paths,source_schemas if any(f.schema_id!=snap.schema_id for f in files) else None)
                # Only generated paths and SQL are used; no client-controlled identifiers/functions.
                with open_query_connection(tmp) as q:
                    expired=threading.Event()
                    def interrupt():
                        expired.set();q.interrupt()
                    timer=threading.Timer(remaining(),interrupt);timer.start()
                    try:
                        cur=q.execute(plan.sql,list(plan.args))
                        rows=[];bytes_out=2;has_more=False
                        while True:
                            remaining()
                            row=cur.fetchone()
                            if row is None:break
                            if len(rows)>=plan.limit:has_more=True;break
                            row=list(row);n=len(json.dumps(row,ensure_ascii=False,default=str,allow_nan=False).encode())+1
                            if bytes_out+n>MAX_RESULT_BYTES:raise QueryLimit("Result byte budget exceeded")
                            bytes_out+=n;rows.append(row)
                    except duckdb.InterruptException as exc:raise QueryTimeout("Query interrupted") from exc
                    finally:
                        timer.cancel();timer.join()
                    if expired.is_set():raise QueryTimeout("Query interrupted")
                for name,action in output_actions.items():
                    index=plan.labels.index(name)
                    for row in rows:row[index]=None if action=="null" else "[REDACTED]"
                remaining()
            lease.check()
            return {"snapshot_id":str(snap.id),"revision":snap.revision,"snapshot_rows":snap.row_count,
                    "columns":list(plan.labels),"rows":rows,"limit":plan.limit,"offset":plan.offset,"has_more":has_more,
                    "verified_files":len(files),"verified_bytes":size,"elapsed_ms":round((time.monotonic()-start)*1000,3)}
        finally:
            try:
                if lease is not None and hasattr(lease,"guard"):lease.__exit__(None,None,None)
            finally:SLOTS.release()
