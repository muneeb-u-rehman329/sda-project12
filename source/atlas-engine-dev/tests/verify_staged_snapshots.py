"""Prepare exactly the retained Phase 02C benchmark transactions; do not publish."""
import json,time
from uuid import UUID
from atlas.connections import db
from atlas.metadata import Catalog
from atlas.snapshots import SnapshotEngine
from dataclasses import asdict

def main():
    c=db();c.autocommit=True
    try:
        rows=c.execute("""SELECT x.id,x.owner_subject,b.row_count FROM atlas.transactions x JOIN atlas.storage_batches b ON b.transaction_id=x.id WHERE x.owner_subject LIKE 'atlas-storage-benchmark-%' AND x.state='STAGED' AND b.state='READY' ORDER BY b.row_count""").fetchall()
        assert [r[2] for r in rows]==[10000,100000,1000000],rows
        for txid,owner,expected in rows:
            cat=Catalog(c,owner);e=SnapshotEngine(cat);tx=cat.get_transaction(txid)
            before=cat.get_table(tx.table_id);start=time.monotonic()
            p=e.prepare(txid,segment_files=2)
            p2,files=e.reconstruct_prepared(txid);after=cat.get_table(tx.table_id)
            assert p==p2 and before==after and after.revision==0
            assert p.row_count==expected==sum(f.rows for f in files)
            assert e.reconstruct_committed(tx.table_id)==() and cat.get_transaction(txid).state=="STAGED"
            assert c.execute("SELECT count(*) FROM atlas.commit_records WHERE table_id=%s",(tx.table_id,)).fetchone()==(0,)
            print(json.dumps({"preparation":asdict(p),"manifest_count":c.execute("SELECT count(*) FROM atlas.prepared_manifests WHERE transaction_id=%s",(txid,)).fetchone()[0],"files_verified":len(files),"prepared_rows":expected,"committed_rows":0,"table_revision":after.revision,"transaction_state":"STAGED","elapsed_seconds":round(time.monotonic()-start,3)},default=str),flush=True)
    finally:c.close()
if __name__=="__main__":main()
