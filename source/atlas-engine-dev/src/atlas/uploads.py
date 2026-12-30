"""Private binary upload gateway. HTTP transport belongs to 03H.
Canonical chunks are write-once; only a verified complete source is finalized.
"""
import hashlib,re,tempfile
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID,uuid4
from botocore.exceptions import ClientError
from atlas.ingestion import IngestionCatalog,UploadChunk,IngestionSource,CHUNK_BYTES,SOURCE_BUCKET
from atlas.metadata import Conflict,NotFound
from atlas.parquet_storage import Objects,IntegrityError

BLOCK=1024*1024
def valid_digest(h):
    if not isinstance(h,str) or not re.fullmatch("[0-9a-f]{64}",h):raise ValueError("Invalid SHA-256")
def chunk_size(u,n):
    if type(n) is not int or not 0<=n<32 or n*CHUNK_BYTES>=u.expected_bytes:raise ValueError("Invalid chunk ordinal")
    return min(CHUNK_BYTES,u.expected_bytes-n*CHUNK_BYTES)
def spool(stream,p,size,digest):
    h=hashlib.sha256();left=size
    with p.open("wb") as f:
        while left:
            b=stream.read(min(BLOCK,left))
            if not isinstance(b,bytes) or not b or len(b)>min(BLOCK,left):raise IntegrityError("Truncated or invalid binary chunk")
            h.update(b);f.write(b);left-=len(b)
        if stream.read(1)!=b"":raise IntegrityError("Oversized binary chunk")
    if h.hexdigest()!=digest:raise IntegrityError("Chunk checksum mismatch")

class UploadGateway:
    def __init__(self,cat,objects=None):
        self.repo=IngestionCatalog(cat);self.cat=cat;self.conn=cat.conn
        self.objects=objects or Objects(bucket=SOURCE_BUCKET)
        if self.objects.bucket!=SOURCE_BUCKET and not re.fullmatch("atlas-ingest-test-source-[a-f0-9]{12}",self.objects.bucket):raise ValueError("Source bucket required")
        if self.objects.bucket!=SOURCE_BUCKET and not self.conn.info.dbname.startswith("atlas_test_"):raise ValueError("Disposable source bucket requires disposable database")
        if self.objects.bucket==SOURCE_BUCKET and self.conn.info.dbname.startswith("atlas_test_"):raise ValueError("Persistent source bucket prohibited in tests")
    def reserve(self,filename,format,size,sha,key):
        return self.repo.reserve_upload(filename,format,size,sha,key)
    @contextmanager
    def _guard(self,id):
        id=UUID(str(id));self.repo.get_upload(id)
        key="atlas-upload:"+str(id)
        if not self.conn.execute("SELECT pg_try_advisory_lock(hashtextextended(%s,0))",(key,)).fetchone()[0]:raise Conflict("Upload busy; retry")
        try:yield id
        finally:
            if not self.conn.closed:self.conn.execute("SELECT pg_advisory_unlock(hashtextextended(%s,0))",(key,))
    def _chunks(self,id):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.upload_chunks WHERE owner_subject=%s AND upload_id=%s ORDER BY ordinal",(self.cat.owner,id))
            return [UploadChunk(**r) for r in c.fetchall()]
    def _source(self,id):
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.sources WHERE owner_subject=%s AND upload_id=%s",(self.cat.owner,id))
            r=c.fetchone()
            return IngestionSource(**r) if r else None
    def _active(self,id):
        u=self.repo.get_upload(id)
        if u.state=="UPLOADING" and self.conn.execute("SELECT expires_at<=clock_timestamp() FROM ingestion.upload_sessions WHERE id=%s",(id,)).fetchone()[0]:
            self.conn.execute("UPDATE ingestion.upload_sessions SET state='EXPIRED' WHERE id=%s AND state='UPLOADING'",(id,))
            raise Conflict("Upload expired")
        if u.state not in ("UPLOADING","FINALIZED"):raise Conflict("Upload is "+u.state)
        return u
    def _verify(self,key,size,digest,whole=None,p=None):
        try:r=self.objects.client.get_object(Bucket=self.objects.bucket,Key=key)
        except ClientError as exc:raise IntegrityError("Chunk object unavailable") from exc
        body=r["Body"];h=hashlib.sha256();n=0;f=None
        try:
            if r["ContentLength"]!=size:raise IntegrityError("Stored chunk length mismatch")
            if p is not None:f=p.open("wb")
            for b in body.iter_chunks(chunk_size=BLOCK):
                n+=len(b)
                if n>size:raise IntegrityError("Stored chunk exceeds size")
                h.update(b)
                if whole is not None:whole.update(b)
                if f is not None:f.write(b)
            if n!=size or h.hexdigest()!=digest:raise IntegrityError("Stored chunk checksum mismatch")
        finally:
            if f is not None:f.close()
            body.close()
    def status(self,id):
        # One consistent catalog snapshot, even while another session finalizes.
        with self.conn.transaction():
            self.conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            u=self.repo.get_upload(UUID(str(id)));cs=self._chunks(u.id);n=(u.expected_bytes+CHUNK_BYTES-1)//CHUNK_BYTES
            have={c.ordinal for c in cs}
            return {"upload":u,"chunks":cs,"missing":[i for i in range(n) if i not in have],"registered_bytes":sum(c.bytes for c in cs),"source":self._source(u.id)}
    def put_chunk(self,id,n,stream,size,digest):
        valid_digest(digest)
        with self._guard(id) as id:
            u=self._active(id);expected=chunk_size(u,n)
            if type(size) is not int or size!=expected:raise ValueError("Incorrect chunk size")
            key=f"uploads/{id}/chunks/{n}"
            prior=next((c for c in self._chunks(id) if c.ordinal==n),None)
            if prior and (prior.bytes,prior.sha256,prior.path)!=(size,digest,key):raise Conflict("Changed chunk")
            if u.state=="FINALIZED" and not prior:raise IntegrityError("Finalized source missing registration")
            # Validate incoming bytes even for replay. One bounded temporary file.
            with tempfile.TemporaryDirectory(prefix="atlas-upload-") as tmp:
                p=Path(tmp)/"chunk";spool(stream,p,size,digest)
                if not prior:
                    try:self.objects.put_once(key,p)
                    except Conflict:pass # lost acknowledgement / crash; verify exact existing bytes
                self._verify(key,size,digest)
                if prior:return prior
                self._active(id)
                with self.conn.transaction(),self.cat._cur() as c:
                    c.execute("INSERT INTO ingestion.upload_chunks(owner_subject,upload_id,ordinal,bytes,sha256,path) VALUES (%s,%s,%s,%s,%s,%s) RETURNING *",(self.cat.owner,id,n,size,digest,key))
                    return UploadChunk(**c.fetchone())
    def _verify_all(self,u,cs):
        count=(u.expected_bytes+CHUNK_BYTES-1)//CHUNK_BYTES
        if [c.ordinal for c in cs]!=list(range(count)):raise Conflict("Missing chunks")
        whole=hashlib.sha256()
        for c in cs:
            if c.path!=f"uploads/{u.id}/chunks/{c.ordinal}" or c.bytes!=chunk_size(u,c.ordinal):raise IntegrityError("Invalid chunk descriptor")
            self._verify(c.path,c.bytes,c.sha256,whole)
        if whole.hexdigest()!=u.expected_sha256:raise IntegrityError("Complete source checksum mismatch")
    def finalize(self,id):
        with self._guard(id) as id:
            u=self._active(id);cs=self._chunks(id)
            self._verify_all(u,cs)
            if u.state=="FINALIZED":
                s=self._source(id)
                if not s or (s.bytes,s.sha256)!=(u.expected_bytes,u.expected_sha256):raise IntegrityError("Finalized source metadata mismatch")
                return s
            self._active(id)
            with self.conn.transaction(),self.cat._cur() as c:
                c.execute("UPDATE ingestion.upload_sessions SET state='FINALIZED' WHERE id=%s AND owner_subject=%s AND state='UPLOADING'",(id,self.cat.owner))
                if c.rowcount!=1:raise Conflict("Upload state changed")
                c.execute("INSERT INTO ingestion.sources(id,owner_subject,upload_id,bytes,sha256) VALUES (%s,%s,%s,%s,%s) RETURNING *",(uuid4(),self.cat.owner,id,u.expected_bytes,u.expected_sha256))
                return IngestionSource(**c.fetchone())
    def recover(self,id):
        # Never adopt unregistered bytes without a matching client retry.
        with self._guard(id) as id:
            u=self.repo.get_upload(id)
            if u.state in ("UPLOADING","FINALIZED"):
                try:u=self._active(id)
                except Conflict:u=self.repo.get_upload(id)
            st=self.status(id)
            if u.state not in ("UPLOADING","FINALIZED"):return st
            for c in st["chunks"]:self._verify(c.path,c.bytes,c.sha256)
            if u.state=="FINALIZED":
                self._verify_all(u,st["chunks"])
                if not st["source"]:raise IntegrityError("Missing source")
            return st
    def abort(self,id):
        with self._guard(id) as id:
            u=self.repo.get_upload(id)
            if u.state=="FINALIZED":raise Conflict("Finalized upload cannot be aborted")
            if u.state=="UPLOADING":
                self.conn.execute("UPDATE ingestion.upload_sessions SET state=CASE WHEN expires_at<=clock_timestamp() THEN 'EXPIRED' ELSE 'ABORTED' END WHERE id=%s",(id,))
            return self.repo.get_upload(id)
    def iter_source(self,source_id):
        # Caller must exhaust iterator before treating complete stream as verified.
        with self.cat._cur() as c:
            c.execute("SELECT * FROM ingestion.sources WHERE owner_subject=%s AND id=%s",(self.cat.owner,UUID(str(source_id))))
            r=c.fetchone()
            if not r:raise NotFound("Source not found")
            s=IngestionSource(**r)
        with self._guard(s.upload_id) as id:
            u=self._active(id)
            if u.state!="FINALIZED" or (s.bytes,s.sha256)!=(u.expected_bytes,u.expected_sha256):raise IntegrityError("Invalid source")
            cs=self._chunks(id)
            if [c.ordinal for c in cs]!=list(range((u.expected_bytes+CHUNK_BYTES-1)//CHUNK_BYTES)):raise IntegrityError("Missing source chunk")
            whole=hashlib.sha256()
            with tempfile.TemporaryDirectory(prefix="atlas-source-") as tmp:
                p=Path(tmp)/"chunk"
                for c in cs:
                    if c.path!=f"uploads/{id}/chunks/{c.ordinal}" or c.bytes!=chunk_size(u,c.ordinal):raise IntegrityError("Invalid chunk descriptor")
                    self._verify(c.path,c.bytes,c.sha256,whole,p)
                    with p.open("rb") as f:
                        while b:=f.read(BLOCK):yield b
                    p.unlink()
            if whole.hexdigest()!=s.sha256:raise IntegrityError("Complete source checksum mismatch")
