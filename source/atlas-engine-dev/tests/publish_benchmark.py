"""Publish the three specific retained benchmark transactions, respecting original expiry."""
import json,time,tempfile
from pathlib import Path
from uuid import UUID
import duckdb
from atlas.connections import db
from atlas.metadata import Catalog,Conflict
from atlas.transactions import Transactions
from dataclasses import asdict

BENCH=[("8d9f62e3-a6e2-4580-8bfe-d131874485fd",10000),("00957586-4ea4-4048-93aa-c6177c0ee0d9",100000),("6566af5a-6f69-4ae7-b881-0bddc37873e0",1000000)]
def main():
    c=db();c.autocommit=True
    try:
        for tid,n in BENCH:
            tid=UUID(tid)
            owner=c.execute("SELECT owner_subject FROM atlas.transactions WHERE id=%s",(tid,)).fetchone()[0]
            assert owner.startswith("atlas-storage-benchmark-")
            cat=Catalog(c,owner);e=Transactions(cat);tx=cat.get_transaction(tid)
            state=e.expire(tid).state
            if state not in ("STAGED","COMMITTED"):
                print(json.dumps({"transaction_id":str(tid),"expected_rows":n,"state":state,"published":False}),flush=True);continue
            p,files=e.snapshots.reconstruct_prepared(tid)
            assert p.row_count==n
            start=time.monotonic()
            try:r=e.commit(tid)
            except Conflict:
                print(json.dumps({"transaction_id":str(tid),"expected_rows":n,"state":cat.get_transaction(tid).state,"published":False}),flush=True);continue
            commit_seconds=time.monotonic()-start
            assert r==e.commit(tid)==e.recover(tid)
            s=cat.get_snapshot(tx.table_id,r.snapshot_id)
            assert s.row_count==n and s.revision==1 and cat.get_table(tx.table_id).revision==1
            assert e.snapshots.reconstruct_committed(tx.table_id,tx.base_snapshot_id)==()
            actual=e.snapshots.reconstruct_committed(tx.table_id,s.id)
            assert actual==files
            count=distinct=0;total=0
            start=time.monotonic()
            with tempfile.TemporaryDirectory() as tmp,duckdb.connect(config={"threads":"1","memory_limit":"128MB"}) as q:
                for f in actual:
                    path=Path(tmp)/"verified.parquet";e.snapshots.objects.download_verified(f,path)
                    a,b,v,lo,hi=q.execute("SELECT count(*),count(DISTINCT f_1),sum(f_3),min(f_1),max(f_1) FROM read_parquet(?)",[str(path)]).fetchone()
                    assert lo==count and hi==count+a-1 and a==b==f.rows
                    count+=a;distinct+=b;total+=v;path.unlink()
            assert count==distinct==n and total==n//1000*499500
            assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE transaction_id=%s",(tid,)).fetchone()==(1,)
            print(json.dumps({"published":True,"previous_state":state,"commit":asdict(r),"rows":count,"unique_ids":distinct,"sum_amount":total,"files":len(actual),"historical_rows":0,"commit_with_verification_seconds":round(commit_seconds,3),"independent_read_seconds":round(time.monotonic()-start,3)},default=str),flush=True)
    finally:c.close()
if __name__=="__main__":main()
