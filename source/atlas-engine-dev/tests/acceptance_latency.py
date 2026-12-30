"""Bounded metadata and prepared-commit latency; disposable test catalog only."""
import json,statistics,math,time,resource,os
from uuid import UUID,uuid4
import psycopg
from atlas.metadata import Catalog
from atlas.connections import db
from atlas.models import FieldSpec,LogicalType
from atlas.parquet_storage import Objects,ParquetStager
from atlas.transactions import Transactions

def metrics(s):
    return {"samples_ms":s,"median_ms":statistics.median(s),"p95_nearest_rank_ms":sorted(s)[math.ceil(.95*len(s))-1],"max_ms":max(s)}

def main():
    with db() as c:
        c.autocommit=True
        tid=UUID("25dd9264-f883-4c2d-a668-4ac3f6de2f0c")
        owner=c.execute("SELECT d.owner_subject FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=%s",(tid,)).fetchone()[0]
        cat=Catalog(c,owner);samples=[]
        for _ in range(50):
            start=time.perf_counter(); t=cat.get_table(tid);s=cat.get_snapshot(tid,t.current_snapshot_id);cols=cat.columns(tid,s.schema_id)
            assert s.row_count==1000000 and len(cols)==3
            samples.append(round((time.perf_counter()-start)*1000,3))
    with psycopg.connect(host=os.environ["ATLAS_DB_HOST"],dbname="atlas_test_web02i",user="atlas_dev",password=os.environ["ATLAS_DB_PASSWORD"],autocommit=True) as c:
        cat=Catalog(c,"atlas-acceptance-latency");o=Objects(bucket="atlas-storage-test-web02i");ds=cat.create_dataset("Latency "+uuid4().hex[:8])
        commit=[]
        for i in range(20):
            t=cat.create_table(ds.id,"Table "+str(i),[FieldSpec("id",LogicalType.INT64,False)])
            x=cat.begin(t.id,"append","append",{});ParquetStager(cat,o).stage(x.id,({"id":j} for j in range(100)))
            tr=Transactions(cat,o);tr.snapshots.prepare(x.id);start=time.perf_counter();r=tr.commit(x.id);commit.append(round((time.perf_counter()-start)*1000,3))
            assert r.revision==1 and cat.get_snapshot(t.id).row_count==100
    print(json.dumps({"metadata":metrics(samples),"prepared_commit_including_verification":metrics(commit),"peak_process_rss_mib":round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,2)}))
if __name__=="__main__":main()
