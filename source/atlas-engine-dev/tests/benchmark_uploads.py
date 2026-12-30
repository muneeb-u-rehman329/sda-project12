"""Real bounded binary upload benchmark; disposable database and exact source bucket."""
import hashlib,io,json,time,resource
from uuid import uuid4
from psycopg import sql
from test_metadata import connect
from atlas.migrate import migrate
from atlas.metadata import Catalog
from atlas.ingestion import ingestion_buckets,CHUNK_BYTES
from atlas.uploads import UploadGateway

def block(n,size):
    # Deterministic pseudorandom bytes with no full-source allocation.
    return hashlib.shake_256(("atlas-upload-benchmark-v1:"+str(n)).encode()).digest(size)
def main():
    db="atlas_test_"+uuid4().hex;o,_=ingestion_buckets(uuid4().hex[:12])
    with connect("atlas_dev") as a:a.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
    try:
        o.ensure()
        with connect(db) as c:
            migrate(c)
            for mib in (10,100,256):
                size=mib*1024**2;count=(size+CHUNK_BYTES-1)//CHUNK_BYTES
                h=hashlib.sha256()
                for n in range(count):h.update(block(n,min(CHUNK_BYTES,size-n*CHUNK_BYTES)))
                digest=h.hexdigest();g=UploadGateway(Catalog(c,"benchmark-"+str(mib)),o)
                u=g.reserve("binary-"+str(mib)+".csv","csv",size,digest,"benchmark")
                start=time.monotonic()
                for n in range(count):
                    b=block(n,min(CHUNK_BYTES,size-n*CHUNK_BYTES));g.put_chunk(u.id,n,io.BytesIO(b),len(b),hashlib.sha256(b).hexdigest())
                elapsed=time.monotonic()-start
                assert g.status(u.id)["missing"]==[]
                start=time.monotonic();s=g.finalize(u.id);finalize=time.monotonic()-start
                start=time.monotonic();h=hashlib.sha256();read=0
                for b in g.iter_source(s.id):h.update(b);read+=len(b)
                verify=time.monotonic()-start
                assert read==size and h.hexdigest()==digest==s.sha256
                assert c.execute("SELECT count(*) FROM ingestion.sources WHERE upload_id=%s",(u.id,)).fetchone()==(1,)
                print(json.dumps({"source_mib":mib,"bytes":size,"chunks":count,"upload_seconds":round(elapsed,3),"finalize_seconds":round(finalize,3),"verified_read_seconds":round(verify,3),"upload_mib_per_second":round(mib/elapsed,3),"sha256":digest,"verified_bytes":read,"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)}),flush=True)
    finally:
        # Exact disposable bucket only; never production source or warehouse.
        for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=o.bucket):
            for x in page.get("Contents",[]):o.client.delete_object(Bucket=o.bucket,Key=x["Key"])
        o.client.delete_bucket(Bucket=o.bucket)
        with connect("atlas_dev") as a:a.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(db)))
if __name__=="__main__":main()
