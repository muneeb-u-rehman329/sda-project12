"""Nine disposable real-file inference workloads; bounded samples, full source verification."""
import hashlib,io,json,time,resource,os,tempfile
from pathlib import Path
from uuid import uuid4
from psycopg import sql
from test_metadata import connect
from benchmark_readers import generate
from atlas.migrate import migrate
from atlas.metadata import Catalog
from atlas.ingestion import ingestion_buckets,CHUNK_BYTES
from atlas.uploads import UploadGateway
from atlas.inference import Inference
def main():
    db="atlas_test_"+uuid4().hex;o,_=ingestion_buckets(uuid4().hex[:12])
    with connect("atlas_dev") as a:a.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
    try:
        o.ensure()
        with connect(db) as c:
            migrate(c)
            for fmt in ("csv","jsonl","parquet"):
                for n in (10000,100000,1000000):
                    with tempfile.TemporaryDirectory(prefix="inference-benchmark-",dir=os.environ["ATLAS_READER_SPOOL"]) as tmp:
                        p=Path(tmp)/("source."+fmt);generate(p,fmt,n);size=p.stat().st_size
                        with p.open("rb") as f:sha=hashlib.file_digest(f,"sha256").hexdigest()
                        g=UploadGateway(Catalog(c,"benchmark-"+fmt),o);u=g.reserve(p.name,fmt,size,sha,str(n))
                        with p.open("rb") as f:
                            i=0
                            while b:=f.read(CHUNK_BYTES):
                                g.put_chunk(u.id,i,io.BytesIO(b),len(b),hashlib.sha256(b).hexdigest());i+=1
                        s=g.finalize(u.id);p.unlink();e=Inference(g);start=time.monotonic();r=e.propose(s.id,"preview-"+str(n));elapsed=time.monotonic()-start
                        fields={f["name"]:f["type"] for f in r["fields"]}
                        assert fields=={"id":"utf8" if fmt=="csv" else "int64","region":"utf8","amount":"int64"}
                        assert r["sampled_rows"]==10000 and r["sampled_bytes"]<=4194304 and r["options"]["truncated"]==(n>10000)
                        assert e.get(r["id"])==r and e.propose(s.id,"preview-"+str(n))==r
                        print(json.dumps({"format":fmt,"source_rows":n,"source_bytes":size,"sampled_rows":r["sampled_rows"],"sampled_bytes":r["sampled_bytes"],"truncated":r["options"]["truncated"],"fields":fields,"preview_seconds":round(elapsed,3),"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)}),flush=True)
    finally:
        for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=o.bucket):
            for x in page.get("Contents",[]):o.client.delete_object(Bucket=o.bucket,Key=x["Key"])
        o.client.delete_bucket(Bucket=o.bucket)
        with connect("atlas_dev") as a:a.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(db)))
if __name__=="__main__":main()
