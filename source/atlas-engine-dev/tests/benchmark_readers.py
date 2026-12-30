"""Nine real generated files, uploaded, finalized and parsed in disposable storage."""
import hashlib,io,json,time,resource,os,tempfile
from pathlib import Path
from uuid import uuid4
from psycopg import sql
import pyarrow as pa,pyarrow.parquet as pq
from test_metadata import connect
from atlas.migrate import migrate
from atlas.metadata import Catalog
from atlas.ingestion import ingestion_buckets,CHUNK_BYTES
from atlas.uploads import UploadGateway
from atlas.readers import SourceReader
REGIONS=["North","South","East","West","Central"]
def generate(p,fmt,n):
    if fmt=="parquet":
        schema=pa.schema([("id",pa.int64()),("region",pa.string()),("amount",pa.int64())])
        with pq.ParquetWriter(p,schema,compression="zstd",write_page_checksum=True) as w:
            for start in range(0,n,8192):
                ids=list(range(start,min(start+8192,n)))
                w.write_table(pa.table({"id":ids,"region":[REGIONS[i%5] for i in ids],"amount":[i%1000 for i in ids]},schema=schema))
    else:
        with p.open("w",encoding="utf-8",newline="") as f:
            if fmt=="csv":f.write("id,region,amount\n")
            for i in range(n):
                if fmt=="csv":f.write(f"{i},{REGIONS[i%5]},{i%1000}\n")
                else:f.write(f'{{"id":{i},"region":"{REGIONS[i%5]}","amount":{i%1000}}}\n')
def main():
    db="atlas_test_"+uuid4().hex;o,_=ingestion_buckets(uuid4().hex[:12])
    with connect("atlas_dev") as a:a.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
    try:
        o.ensure()
        with connect(db) as c:
            migrate(c)
            for fmt in ("csv","jsonl","parquet"):
                for n in (10000,100000,1000000):
                    with tempfile.TemporaryDirectory(prefix="benchmark-",dir=os.environ["ATLAS_READER_SPOOL"]) as tmp:
                        p=Path(tmp)/("source."+fmt);start=time.monotonic();generate(p,fmt,n);gen=time.monotonic()-start
                        size=p.stat().st_size
                        with p.open("rb") as f:sha=hashlib.file_digest(f,"sha256").hexdigest()
                        g=UploadGateway(Catalog(c,"bench-"+fmt),o);u=g.reserve(p.name,fmt,size,sha,str(n))
                        start=time.monotonic()
                        with p.open("rb") as f:
                            i=0
                            while b:=f.read(CHUNK_BYTES):
                                g.put_chunk(u.id,i,io.BytesIO(b),len(b),hashlib.sha256(b).hexdigest());i+=1
                        s=g.finalize(u.id);upload=time.monotonic()-start;p.unlink()
                        start=time.monotonic();count=total=0
                        for row in SourceReader(g).rows(s.id):
                            expect={"id":count,"region":REGIONS[count%5],"amount":count%1000}
                            if fmt=="csv":expect={k:str(v) for k,v in expect.items()}
                            assert row==expect,(count,row)
                            total+=int(row["amount"]);count+=1
                        elapsed=time.monotonic()-start
                        assert count==n and total==n//1000*499500
                        print(json.dumps({"format":fmt,"rows":count,"bytes":size,"sha256":sha,"generation_seconds":round(gen,3),"upload_finalize_seconds":round(upload,3),"verified_parse_seconds":round(elapsed,3),"rows_per_second":round(n/elapsed),"sum":total,"mismatches":0,"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)}),flush=True)
    finally:
        for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=o.bucket):
            for x in page.get("Contents",[]):o.client.delete_object(Bucket=o.bucket,Key=x["Key"])
        o.client.delete_bucket(Bucket=o.bucket)
        with connect("atlas_dev") as a:a.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(db)))
if __name__=="__main__":main()
