"""Three million-row managed jobs, no publication."""
import hashlib,io,json,time,resource,os,tempfile
from pathlib import Path
from uuid import uuid4
from psycopg import sql
import pyarrow as pa,pyarrow.parquet as pq
from test_metadata import connect
from test_ingestion_foundation import job,attempt
from test_inference import table
from atlas.migrate import migrate
from atlas.metadata import Catalog
from atlas.ingestion import ingestion_buckets,CHUNK_BYTES
from atlas.uploads import UploadGateway
from atlas.inference import Inference
from atlas.validation import Validation
from atlas.jobs import Jobs
REGIONS=["North","South","East","West","Central"]
N=1000000
def generate(p,fmt):
    if fmt=="parquet":
        schema=pa.schema([("id",pa.int64()),("region",pa.string()),("amount",pa.int64())])
        with pq.ParquetWriter(p,schema,compression="zstd",write_page_checksum=True) as w:
            for start in range(0,N,8192):
                ids=list(range(start,min(start+8192,N)))
                w.write_table(pa.table({"id":ids,"region":[REGIONS[i%5] for i in ids],"amount":[None if i%100==99 else i%1000 for i in ids]},schema=schema))
    else:
        with p.open("w",encoding="utf-8",newline="") as f:
            if fmt=="csv":f.write("id,region,amount\n")
            for i in range(N):
                bad=i%100==99
                if fmt=="csv":f.write(f"{i},{REGIONS[i%5]},{'invalid' if bad else i%1000}\n")
                else:f.write(f'{{"id":{i},"region":"{REGIONS[i%5]}","amount":{"null" if bad else i%1000}}}\n')
def main():
    db="atlas_test_"+uuid4().hex;s,q=ingestion_buckets(uuid4().hex[:12])
    with connect("atlas_dev") as a:a.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db)))
    try:
        s.ensure();q.ensure()
        with connect(db) as c:
            migrate(c);cat=Catalog(c,"alice");g=UploadGateway(cat,s);inf=Inference(g);v=Validation(g,q)
            for fmt in ("csv","jsonl","parquet"):
                with tempfile.TemporaryDirectory(prefix="validation-bench-",dir=os.environ["ATLAS_READER_SPOOL"]) as tmp:
                    p=Path(tmp)/("source."+fmt);generate(p,fmt);size=p.stat().st_size
                    with p.open("rb") as f:sha=hashlib.file_digest(f,"sha256").hexdigest()
                    u=g.reserve(p.name,fmt,size,sha,fmt)
                    with p.open("rb") as f:
                        i=0
                        while b:=f.read(CHUNK_BYTES):
                            g.put_chunk(u.id,i,io.BytesIO(b),len(b),hashlib.sha256(b).hexdigest());i+=1
                    source=g.finalize(u.id);p.unlink()
                    proposal=inf.propose(source.id,fmt,max_rows=1)
                    t=table(cat,[("id","int64",False),("region","utf8",False),("amount","int64",False)])
                    approval=inf.approve(proposal["id"],t.id,0,{"id":1,"region":2,"amount":3},fmt,confirm=True,allow_risk=True)
                    repo=Jobs(c);start=time.monotonic();j=repo.submit("alice",approval["id"],fmt,mode="threshold",bps=100,max_bad=10000)["id"];submit_ms=(time.monotonic()-start)*1000
                    start=time.monotonic();claim=repo.claim("benchmark");claim_ms=(time.monotonic()-start)*1000;assert claim.job_id==j;a=claim.attempt_id
                    expected=0;valid_sum=0;count=0
                    def check(row):
                        nonlocal expected,valid_sum,count
                        if expected%100==99:expected+=1
                        assert row=={"id":expected,"region":REGIONS[expected%5],"amount":expected%1000},(expected,row)
                        valid_sum+=row["amount"];expected+=1;count+=1
                    start=time.monotonic();status=repo.execute(claim,s,q,on_valid=check);elapsed=time.monotonic()-start
                    assert status["state"]=="VALIDATED";r=v.result(j,a)
                    assert r["complete"] and r["outcome"]=="ACCEPTED" and r["processed_rows"]==N and r["valid_rows"]==count==990000 and r["rejected_rows"]==r["quarantined_rows"]==10000
                    assert valid_sum==sum(i%1000 for i in range(N) if i%100!=99)
                    files=v._files(j,a);errors=[]
                    for offset in range(0,10000,1000):errors.extend(v.errors(j,a,offset=offset,limit=1000))
                    assert [x["row"] for x in errors]==list(range(100,N+1,100))
                    assert all(x["field_id"]==3 and x["code"]==("TYPE" if fmt=="csv" else "REQUIRED") for x in errors)
                    assert cat.get_table(t.id).revision==0 and c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(0,)
                    print(json.dumps({"format":fmt,"source_bytes":size,"processed":N,"valid":count,"rejected":10000,"quarantined":10000,"quarantine_files":len(files),"quarantine_bytes":sum(f["bytes"] for f in files),"job_seconds":round(elapsed,3),"submit_ms":round(submit_ms,3),"claim_ms":round(claim_ms,3),"rows_per_second":round(N/elapsed),"valid_sum":valid_sum,"mismatches":0,"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)}),flush=True)
    finally:
        for o in (s,q):
            for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=o.bucket):
                for x in page.get("Contents",[]):o.client.delete_object(Bucket=o.bucket,Key=x["Key"])
            o.client.delete_bucket(Bucket=o.bucket)
        with connect("atlas_dev") as a:a.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(db)))
if __name__=="__main__":main()
