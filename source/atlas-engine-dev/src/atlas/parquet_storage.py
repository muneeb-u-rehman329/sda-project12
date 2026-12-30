"""ATF-1 bounded Parquet staging. No snapshot publication or destructive GC."""
import hashlib
import math
import os
import tempfile
from atlas.coordination import guarded
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from pathlib import Path
from uuid import uuid4
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
from psycopg.types.json import Jsonb
from atlas.metadata import Conflict,NotFound,record
from atlas.models import DataFile

BUCKET="atlas-warehouse"
MAX_OBJECT_BYTES=64*1024*1024
MAX_BATCH_BYTES=4*1024*1024
MAX_FIELD_BYTES=4096
MAX_FILES=1000
TYPES={"boolean":pa.bool_(),"int64":pa.int64(),"double":pa.float64(),"utf8":pa.string(),"date":pa.date32(),"timestamp_utc":pa.timestamp("us",tz="UTC")}
pa.set_cpu_count(1)
pa.set_io_thread_count(1)

class IntegrityError(RuntimeError):pass
class InvalidRow(ValueError):pass

def object_client():
    return boto3.client("s3",endpoint_url="http://"+os.environ["ATLAS_STORAGE_ENDPOINT"],
        aws_access_key_id=os.environ["ATLAS_STORAGE_ACCESS"],aws_secret_access_key=os.environ["ATLAS_STORAGE_SECRET"],
        region_name="us-east-1",config=Config(signature_version="s3v4",s3={"addressing_style":"path"},
          connect_timeout=5,read_timeout=30,retries={"total_max_attempts":1},
          request_checksum_calculation="when_required",response_checksum_validation="when_required"))

def file_hash(path):
    h=hashlib.sha256()
    with open(path,"rb") as f:
        for chunk in iter(lambda:f.read(1024*1024),b""):h.update(chunk)
    return h.hexdigest()

class Objects:
    """Write-once API, fail closed when conditional creation is unavailable."""
    def __init__(self,client=None,bucket=BUCKET):
        self.client=client or object_client();self.bucket=bucket
    def ensure(self):
        try:self.client.head_bucket(Bucket=self.bucket)
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"]!=404:raise
            self.client.create_bucket(Bucket=self.bucket)
    def put_once(self,key,path):
        size=path.stat().st_size
        if not 0<size<=MAX_OBJECT_BYTES:raise IntegrityError("Object size outside supported bounds")
        with path.open("rb") as f:
            try:self.client.put_object(Bucket=self.bucket,Key=key,Body=f,ContentLength=size,IfNoneMatch="*")
            except ClientError as exc:
                if exc.response["ResponseMetadata"]["HTTPStatusCode"] in (409,412):raise Conflict("Object already exists") from exc
                raise
    def download_verified(self,descriptor,path):
        expected=f"tables/{descriptor.table_id}/data/{descriptor.id}.parquet"
        if descriptor.path!=expected or not 0<descriptor.bytes<=MAX_OBJECT_BYTES:raise IntegrityError("Invalid descriptor")
        try:r=self.client.get_object(Bucket=self.bucket,Key=descriptor.path)
        except ClientError as exc:raise IntegrityError("Referenced object unavailable") from exc
        body=r["Body"];h=hashlib.sha256();size=0
        try:
            if r["ContentLength"]!=descriptor.bytes:raise IntegrityError("Object length mismatch")
            with path.open("wb") as f:
                for chunk in body.iter_chunks(chunk_size=1024*1024):
                    size+=len(chunk)
                    if size>descriptor.bytes:raise IntegrityError("Object length exceeds metadata")
                    h.update(chunk);f.write(chunk)
            if size!=descriptor.bytes or h.hexdigest()!=descriptor.sha256:raise IntegrityError("Object checksum mismatch")
            try:
                p=pq.ParquetFile(path)
                md=p.schema_arrow.metadata or {}
                if p.metadata.num_rows!=descriptor.rows or md.get(b"atlas.table")!=str(descriptor.table_id).encode() or md.get(b"atlas.schema")!=str(descriptor.schema_id).encode() or md.get(b"atlas.format")!=b"1":
                    raise IntegrityError("Parquet footer mismatch")
            except (pa.ArrowException,OSError) as exc:raise IntegrityError("Invalid Parquet footer") from exc
        except BaseException:
            path.unlink(missing_ok=True);raise
        finally:body.close()

def arrow_schema(columns,table_id,schema_id):
    return pa.schema([pa.field(c.physical_name,TYPES[c.logical_type],nullable=c.nullable,
        metadata={b"PARQUET:field_id":str(c.field_id).encode()}) for c in columns],
        metadata={b"atlas.format":b"1",b"atlas.table":str(table_id).encode(),b"atlas.schema":str(schema_id).encode()})

def validate_value(value,column):
    if value is None:
        if not column.nullable:raise InvalidRow("Null in required field")
        return None,1
    t=column.logical_type
    if t=="boolean" and type(value) is bool:return value,1
    if t=="int64" and type(value) is int and -(2**63)<=value<2**63:return value,8
    if t=="double" and type(value) in (int,float):
        try:v=float(value)
        except OverflowError:raise InvalidRow("Double out of range")
        if math.isfinite(v):return v,8
    if t=="utf8" and isinstance(value,str):
        if len(value)>MAX_FIELD_BYTES:raise InvalidRow("UTF-8 value too large")
        try:n=len(value.encode("utf-8"))
        except UnicodeError:raise InvalidRow("Invalid UTF-8")
        if n<=MAX_FIELD_BYTES:return value,n+8
    if t=="date" and type(value) is date:return value,4
    if t=="timestamp_utc" and isinstance(value,datetime) and value.utcoffset()==timedelta(0):return value,8
    raise InvalidRow("Invalid value for field "+column.name)

def batches(rows,columns,schema,batch_rows=8192):
    if type(batch_rows) is not int or not 1<=batch_rows<=8192:raise ValueError("Invalid batch size")
    names={c.name for c in columns};buf=[[] for _ in columns];used=0;count=0
    for index,row in enumerate(rows):
        if not isinstance(row,Mapping) or set(row)!=names:raise InvalidRow(f"Row {index}: missing or unexpected fields")
        values=[];cost=0
        for c in columns:
            v,n=validate_value(row[c.name],c);values.append(v);cost+=n+16
        if cost>MAX_BATCH_BYTES:raise InvalidRow("Row exceeds batch byte budget")
        if count and (count>=batch_rows or used+cost>MAX_BATCH_BYTES):
            yield pa.RecordBatch.from_arrays([pa.array(b,type=f.type) for b,f in zip(buf,schema)],schema=schema),used
            buf=[[] for _ in columns];used=count=0
        for b,v in zip(buf,values):b.append(v)
        used+=cost;count+=1
    if count:yield pa.RecordBatch.from_arrays([pa.array(b,type=f.type) for b,f in zip(buf,schema)],schema=schema),used

def json_stat(v):
    return v.isoformat() if isinstance(v,(date,datetime)) else v

class Stats:
    def __init__(self,columns):
        self.columns=columns;self.values={c.physical_name:{"null_count":0} for c in columns}
        self.omit=set()
    def update(self,batch):
        for i,c in enumerate(self.columns):
            a=batch.column(i);s=self.values[c.physical_name];s["null_count"]+=a.null_count
            if i>=32 or c.physical_name in self.omit or a.null_count==len(a):continue
            mm=pc.min_max(a).as_py();lo,hi=map(json_stat,(mm["min"],mm["max"]))
            if c.logical_type=="utf8" and max(len(lo.encode()),len(hi.encode()))>64:
                self.omit.add(c.physical_name);s.pop("min",None);s.pop("max",None);continue
            s["min"]=min(s.get("min",lo),lo);s["max"]=max(s.get("max",hi),hi)

@dataclass(frozen=True)
class StageResult:
    transaction_id:object
    rows:int
    files:tuple

class ParquetStager:
    def __init__(self,catalog,objects=None,*,maintenance=False):
        self.catalog=catalog;self.conn=catalog.conn;self.objects=objects or Objects();self.maintenance=maintenance
        if not self.conn.autocommit:raise ValueError("Stager requires autocommit connection; owns short DB transactions")
    def _reserve(self,transaction_id):
        tx=self.catalog.get_transaction(transaction_id)
        if tx.operation!="append" and not (self.maintenance and tx.operation=="compact"):raise Conflict("Only append staging implemented")
        with self.conn.transaction(),self.catalog._cur() as cur:
            t=self.catalog._table(cur,tx.table_id,True)
            cur.execute("SELECT * FROM atlas.transactions WHERE id=%s AND owner_subject=%s AND state='OPEN' AND expires_at>clock_timestamp() FOR UPDATE",(tx.id,self.catalog.owner))
            if cur.fetchone() is None:raise Conflict("Transaction not open or expired")
            if t.revision!=tx.base_revision:raise Conflict("Stale transaction")
            cur.execute("INSERT INTO atlas.storage_batches(transaction_id,table_id,schema_id,state) VALUES (%s,%s,%s,'WRITING') ON CONFLICT DO NOTHING RETURNING transaction_id",(tx.id,t.id,t.current_schema_id))
            if cur.fetchone() is None:raise Conflict("Storage batch already reserved; use a new transaction")
        return tx,t
    def _register(self,tx,desc,ordinal):
        with self.conn.transaction():
            self.conn.execute("INSERT INTO atlas.data_files(id,table_id,path,sha256,bytes,rows,schema_id,stats) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)",(desc.id,desc.table_id,desc.path,desc.sha256,desc.bytes,desc.rows,desc.schema_id,Jsonb(desc.stats)))
            self.conn.execute("INSERT INTO atlas.staged_files(table_id,transaction_id,file_id,ordinal) VALUES (%s,%s,%s,%s)",(desc.table_id,tx.id,desc.id,ordinal))
    @guarded(by_transaction=True)
    def stage(self,transaction_id,rows,*,batch_rows=8192,file_rows=250000):
        if type(file_rows) is not int or not 1<=file_rows<=250000:raise ValueError("Invalid file row bound")
        tx,t=self._reserve(transaction_id);out=[];total=0;writer=None
        try:
            columns=self.catalog.columns(t.id,t.current_schema_id)
            schema=arrow_schema(columns,t.id,t.current_schema_id)
            self.objects.ensure()
            with tempfile.TemporaryDirectory(prefix="atlas-stage-") as tmp:
                path=Path(tmp)/"data.parquet";verify=Path(tmp)/"verify.parquet"
                count=used=0;stats=Stats(columns)
                def finish():
                    nonlocal writer,count,used,stats,total
                    writer.close();writer=None
                    size=path.stat().st_size
                    if size>MAX_OBJECT_BYTES:raise IntegrityError("Parquet exceeds object limit")
                    if len(out)>=MAX_FILES:raise IntegrityError("Too many files in one batch")
                    fid=uuid4();key=f"tables/{t.id}/data/{fid}.parquet"
                    desc=DataFile(fid,t.id,key,file_hash(path),size,count,t.current_schema_id,stats.values)
                    self.objects.put_once(key,path)
                    self.objects.download_verified(desc,verify)
                    self._register(tx,desc,len(out));out.append(desc);total+=count
                    path.unlink();verify.unlink();count=used=0;stats=Stats(columns)
                for batch,nbytes in batches(rows,columns,schema,batch_rows):
                    offset=0
                    while offset<batch.num_rows:
                        if writer is not None and used+nbytes>32*1024*1024:finish()
                        n=min(file_rows-count,batch.num_rows-offset)
                        piece=batch.slice(offset,n)
                        if writer is None:writer=pq.ParquetWriter(path,schema,compression="zstd",write_statistics=True)
                        writer.write_batch(piece);stats.update(piece);count+=n;offset+=n
                        used+=math.ceil(nbytes*n/batch.num_rows)
                        if count==file_rows:finish()
                if writer is not None:finish()
                if not out:raise InvalidRow("Empty append")
            with self.conn.transaction(),self.catalog._cur() as cur:
                self.catalog._table(cur,t.id,True)
                cur.execute("UPDATE atlas.transactions SET state='STAGED' WHERE id=%s AND state='OPEN' AND expires_at>clock_timestamp() AND base_revision=(SELECT revision FROM atlas.tables WHERE id=%s) RETURNING id",(tx.id,t.id))
                if cur.fetchone() is None:raise Conflict("Transaction changed or expired during staging")
                cur.execute("UPDATE atlas.storage_batches SET state='READY',finished_at=clock_timestamp(),row_count=%s,file_count=%s WHERE transaction_id=%s AND state='WRITING'",(total,len(out),tx.id))
                self.catalog._audit(cur,t.id,"storage.stage",{"transaction_id":str(tx.id),"rows":total,"files":len(out)})
            return StageResult(tx.id,total,tuple(out))
        except BaseException:
            if writer is not None:
                try:writer.close()
                except Exception:pass
            # Objects already uploaded remain invisible; later reconciliation owns cleanup.
            with self.conn.transaction():
                self.conn.execute("UPDATE atlas.storage_batches SET state='FAILED',finished_at=clock_timestamp(),row_count=%s,file_count=%s WHERE transaction_id=%s AND state='WRITING'",(total,len(out),tx.id))
            raise
