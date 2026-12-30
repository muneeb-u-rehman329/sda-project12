"""Measured end-to-end snapshot-bound query runs on the retained benchmark tables."""
import json,statistics,math,resource
from uuid import UUID
from atlas.connections import db
from atlas.metadata import Catalog
from atlas.query import QueryEngine
TABLES=[("764096f5-d093-46e7-bd46-199a487937cb",10000),("1727d96f-21f4-4f1a-89bc-74a95a22daec",100000),("25dd9264-f883-4c2d-a668-4ac3f6de2f0c",1000000)]
def main():
    with db() as c:
        c.autocommit=True
        for tid,n in TABLES:
            tid=UUID(tid)
            owner=c.execute("SELECT d.owner_subject FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=%s",(tid,)).fetchone()[0]
            assert owner.startswith("atlas-storage-benchmark-")
            q=QueryEngine(Catalog(c,owner))
            tests=[
              ("aggregate",{"aggregates":[{"op":"count","alias":"n"},{"op":"count_distinct","column":"order_id","alias":"unique"},{"op":"sum","column":"amount","alias":"total"}]},[[n,n,n//1000*499500.0]]),
              ("filter",{"select":["order_id","region"],"filters":[{"column":"region","op":"eq","value":"North"},{"column":"order_id","op":"gte","value":n-100}],"limit":100},[[i,"North"] for i in range(n-100,n,5)]),
              ("group",{"group_by":["region"],"aggregates":[{"op":"count","alias":"n"}]},[[v,n//5] for v in ["Central","East","North","South","West"]]),
              ("page",{"select":["order_id","amount"],"sort":[{"column":"order_id","direction":"desc"}],"offset":100,"limit":25},[[i,float(i%1000)] for i in range(n-101,n-126,-1)])
            ]
            for name,spec,expected in tests:
                samples=[]
                for i in range(5):
                    r=q.execute(tid,spec,revision=1)
                    assert r["rows"]==expected,(name,r["rows"],expected)
                    samples.append(r["elapsed_ms"])
                ordered=sorted(samples)
                print(json.dumps({"table_rows":n,"query":name,"samples_ms":samples,"median_ms":statistics.median(samples),"sample_max_ms":max(samples),"verified_files":r["verified_files"],"verified_bytes":r["verified_bytes"],"result_rows":len(r["rows"]),"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)},default=str),flush=True)
            r=q.execute(tid,{"aggregates":[{"op":"count","alias":"n"}]},revision=0)
            assert r["rows"]==[[0]]
            print(json.dumps({"table_rows":n,"query":"historical_v0","elapsed_ms":r["elapsed_ms"],"rows":r["rows"],"revision":r["revision"]}),flush=True)
if __name__=="__main__":main()
