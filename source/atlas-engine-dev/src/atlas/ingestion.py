"""Phase 03A metadata and storage foundation. No upload finalizer or job execution."""
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID,uuid4
from atlas.metadata import canonical_hash,Conflict,NotFound
from atlas.parquet_storage import Objects
import re

CHUNK_BYTES=8*1024**2
MAX_SOURCE_BYTES=256*1024**2
SOURCE_BUCKET="atlas-ingestion-source"
QUARANTINE_BUCKET="atlas-ingestion-quarantine"
@dataclass(frozen=True)
class UploadSession:
    id:UUID;owner_subject:str;idempotency_key:str;request_hash:str;filename:str;format:str;expected_bytes:int;expected_sha256:str;state:str;created_at:datetime;expires_at:datetime
@dataclass(frozen=True)
class UploadChunk:
    owner_subject:str;upload_id:UUID;ordinal:int;bytes:int;sha256:str;path:str;created_at:datetime
@dataclass(frozen=True)
class IngestionSource:
    id:UUID;owner_subject:str;upload_id:UUID;bytes:int;sha256:str;created_at:datetime
@dataclass(frozen=True)
class ValidationPolicy:
    id:UUID;owner_subject:str;mode:str;max_error_bps:int;max_rejected_rows:int
@dataclass(frozen=True)
class SchemaProposal:
    id:UUID;owner_subject:str;source_id:UUID;fields:list;sampled_rows:int;sampled_bytes:int;created_at:datetime
@dataclass(frozen=True)
class IngestionJob:
    id:UUID;owner_subject:str;table_id:UUID;source_id:UUID;policy_id:UUID;proposal_id:UUID;base_revision:int;base_snapshot_id:UUID;schema_id:UUID;idempotency_key:str;request_hash:str;state:str;cancel_requested:bool;quarantine_budget:int;created_at:datetime
@dataclass(frozen=True)
class ColumnMapping:
    owner_subject:str;job_id:UUID;table_id:UUID;schema_id:UUID;source_name:str;field_id:int
@dataclass(frozen=True)
class IngestionAttempt:
    id:UUID;owner_subject:str;job_id:UUID;ordinal:int;transaction_id:UUID|None;state:str;created_at:datetime
@dataclass(frozen=True)
class WorkerLease:
    owner_subject:str;job_id:UUID;attempt_id:UUID;worker_id:str;generation:int;fence:UUID;heartbeat_at:datetime;expires_at:datetime
@dataclass(frozen=True)
class QuarantineFile:
    id:UUID;owner_subject:str;job_id:UUID;attempt_id:UUID;ordinal:int;path:str;sha256:str;bytes:int;rejected_rows:int
@dataclass(frozen=True)
class IngestionProgress:
    owner_subject:str;job_id:UUID;attempt_id:UUID;bytes_read:int;processed_rows:int;valid_rows:int;rejected_rows:int;updated_at:datetime
@dataclass(frozen=True)
class IngestionReceipt:
    owner_subject:str;job_id:UUID;attempt_id:UUID;transaction_id:UUID;accepted_rows:int;rejected_rows:int;created_at:datetime

class IngestionCatalog:
    def __init__(self,cat):
        if not cat.conn.autocommit:raise ValueError("Autocommit required")
        self.cat=cat;self.conn=cat.conn;self.owner=cat.owner
    def reserve_upload(self,filename,format,size,sha,key):
        if not isinstance(filename,str) or not 1<=len(filename)<=255 or filename in (".","..") or any(x in filename for x in ("/","\\","\x00")):raise ValueError("Invalid filename")
        if format not in ("csv","jsonl","parquet") or type(size) is not int or not 1<=size<=MAX_SOURCE_BYTES or not isinstance(sha,str) or not re.fullmatch("[0-9a-f]{64}",sha) or not isinstance(key,str) or not 1<=len(key)<=128:raise ValueError("Invalid upload")
        h=canonical_hash({"filename":filename,"format":format,"size":size,"sha256":sha})
        with self.conn.transaction(),self.cat._cur() as c:
            c.execute("SELECT pg_advisory_xact_lock(470301)")
            c.execute("SELECT * FROM ingestion.upload_sessions WHERE owner_subject=%s AND idempotency_key=%s",(self.owner,key))
            row=c.fetchone()
            if row:
                if row["request_hash"]!=h:raise Conflict("Changed upload request")
                return UploadSession(**row)
            c.execute("INSERT INTO ingestion.upload_sessions(id,owner_subject,idempotency_key,request_hash,filename,format,expected_bytes,expected_sha256,expires_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp()+interval '23 hours') RETURNING *",(uuid4(),self.owner,key,h,filename,format,size,sha))
            return UploadSession(**c.fetchone())
    def get_upload(self,id):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.upload_sessions WHERE owner_subject=%s AND id=%s",(self.owner,id))
            row=c.fetchone()
            if not row:raise NotFound("Upload not found")
            return UploadSession(**row)
    def get_job(self,id):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.jobs WHERE owner_subject=%s AND id=%s",(self.owner,id))
            row=c.fetchone()
            if not row:raise NotFound("Job not found")
            return IngestionJob(**row)

def ingestion_buckets(test_suffix=None):
    if test_suffix is None:return Objects(bucket=SOURCE_BUCKET),Objects(bucket=QUARANTINE_BUCKET)
    if not re.fullmatch("[a-f0-9]{12}",test_suffix):raise ValueError("Invalid disposable suffix")
    return Objects(bucket="atlas-ingest-test-source-"+test_suffix),Objects(bucket="atlas-ingest-test-quarantine-"+test_suffix)
