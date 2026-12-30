"""Disposable compaction benchmark; never changes retained benchmark tables."""
import json,time,statistics,resource
from uuid import uuid4
from psycopg import sql
from test_parquet_storage import connect
from atlas.metadata import Catalog
from atlas.models import FieldSpec,LogicalType
from atlas.migrate import migrate
from atlas.parquet_storage import Objects,ParquetStager
from atlas.transactions import Transactions
from atlas.query import QueryEngine
from atlas.maintenance import Maintenance

def main():
    name="atlas_test_"+uuid4().hex;bucket="atlas-storage-test-"+uuid4().hex[:12]
    with connect("atlas_dev") as admin:admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    o=Objects(bucket=bucket);o.ensure()
    try:
        with connect(name) as c:
            migrate(c);cat=Catalog(c,"maintenance-benchmark");ds=cat.create_dataset("Disposable benchmark")
            t=cat.create_table(ds.id,"Sales",[FieldSpec("id",LogicalType.INT64,False),FieldSpec("region",LogicalType.UTF8),FieldSpec("amount",LogicalType.DOUBLE)])
            x=cat.begin(t.id,"append","initial",{});n=100000
            ParquetStager(cat,o).stage(x.id,({"id":i,"region":None if i%2==0 else "North","amount":float(i%1000)} for i in range(n)),file_rows=2500)
            tr=Transactions(cat,o);tr.snapshots.prepare(x.id);r=tr.commit(x.id)
            m=Maintenance(cat,o);q=QueryEngine(cat,o)
            workloads=[
                ("filter",{"select":["id"],"filters":[{"column":"id","op":"gte","value":99980}]},[[i] for i in range(99980,100000)]),
                ("aggregate",{"aggregates":[{"op":"count","alias":"n"},{"op":"count_distinct","column":"id","alias":"unique"},{"op":"sum","column":"amount","alias":"sum"}]},[[n,n,49950000.0]]),
                ("page",{"select":["id","amount"],"sort":[{"column":"id","direction":"desc"}],"limit":25},[[i,float(i%1000)] for i in range(n-1,n-26,-1)])
            ]
            def measure(sid):
                output={}
                for label,spec,expected in workloads:
                    samples=[]
                    for _ in range(5):
                        v=q.execute(t.id,spec,snapshot_id=sid);assert v["rows"]==expected
                        samples.append(v["elapsed_ms"])
                    output[label]={"samples_ms":samples,"median_ms":statistics.median(samples),"max_ms":max(samples)}
                return output
            before=m.engine.reconstruct_committed(t.id);a=measure(r.snapshot_id)
            start=time.monotonic();r2=m.compact(t.id,"compact");compact_seconds=time.monotonic()-start
            after=m.engine.reconstruct_committed(t.id);b=measure(r2.snapshot_id)
            assert len(before)==40 and len(after)==1
            assert m.engine.reconstruct_committed(t.id,r.snapshot_id)==before
            assert q.execute(t.id,workloads[1][1],snapshot_id=r.snapshot_id)["rows"]==workloads[1][2]
            print(json.dumps({"rows":n,"before_files":len(before),"after_files":len(after),"before_bytes":sum(f.bytes for f in before),"after_bytes":sum(f.bytes for f in after),"compaction_seconds":round(compact_seconds,3),"before":a,"after":b,"historical_files_retained":len(before),"exact_ordered_comparison":"PASS","peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)},default=str),flush=True)
    finally:
        for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for item in page.get("Contents",[]):o.client.delete_object(Bucket=bucket,Key=item["Key"])
        o.client.delete_bucket(Bucket=bucket)
        with connect("atlas_dev") as admin:admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
if __name__=="__main__":main()
