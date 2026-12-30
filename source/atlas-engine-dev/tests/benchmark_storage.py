"""Sequential real storage benchmark. Staged data stays unpublished."""
import json,time,resource,tempfile
from pathlib import Path
from uuid import uuid4
import duckdb
from atlas.connections import db
from atlas.metadata import Catalog
from atlas.models import FieldSpec,LogicalType
from atlas.parquet_storage import ParquetStager,Objects

def run():
    c=db();c.autocommit=True
    cat=Catalog(c,"atlas-storage-benchmark-"+uuid4().hex)
    ds=cat.create_dataset("Synthetic sales storage benchmark")
    objects=Objects();results=[]
    try:
        for n in (10000,100000,1000000):
            table=cat.create_table(ds.id,"Sales "+str(n),[FieldSpec("order_id",LogicalType.INT64,False),FieldSpec("region",LogicalType.UTF8,False),FieldSpec("amount",LogicalType.DOUBLE,False)])
            tx=cat.begin(table.id,"append","benchmark-"+str(n),{"rows":n},ttl_seconds=3600)
            start=time.monotonic()
            source=({"order_id":i,"region":("North","South","East","West","Central")[i%5],"amount":float(i%1000)} for i in range(n))
            r=ParquetStager(cat,objects).stage(tx.id,source)
            elapsed=time.monotonic()-start
            start=time.monotonic();count=0;distinct=0;total=0;minimum=None;maximum=None
            with tempfile.TemporaryDirectory() as tmp,duckdb.connect(config={"threads":"1","memory_limit":"128MB"}) as q:
                for f in r.files:
                    path=Path(tmp)/"verified.parquet"
                    objects.download_verified(f,path)
                    a,b,s,lo,hi=q.execute("SELECT count(*),count(DISTINCT f_1),sum(f_3),min(f_1),max(f_1) FROM read_parquet(?)",[str(path)]).fetchone()
                    assert lo==count and hi==count+a-1 and a==b==f.rows
                    count+=a;distinct+=b;total+=s
                    minimum=lo if minimum is None else min(minimum,lo);maximum=hi if maximum is None else max(maximum,hi)
                    path.unlink()
            read_seconds=time.monotonic()-start
            assert count==distinct==n==r.rows and total==n//1000*499500 and minimum==0 and maximum==n-1
            assert cat.get_snapshot(table.id).row_count==0 and cat.get_transaction(tx.id).state=="STAGED"
            result={"rows":n,"files":len(r.files),"bytes":sum(f.bytes for f in r.files),"stage_seconds":round(elapsed,3),"rows_per_second":round(n/elapsed),"verified_read_seconds":round(read_seconds,3),"unique_ids":distinct,"sum_amount":total,"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2),"table_id":str(table.id),"transaction_id":str(tx.id),"snapshot_rows":0,"transaction_state":"STAGED","file_descriptors":[{"id":str(f.id),"path":f.path,"sha256":f.sha256,"rows":f.rows,"bytes":f.bytes} for f in r.files]}
            results.append(result);print(json.dumps(result),flush=True)
    finally:c.close()
if __name__=="__main__":run()
