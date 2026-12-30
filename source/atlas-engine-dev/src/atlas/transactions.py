"""ATF-1 append publication. Storage verification precedes a short atomic SQL commit.
No GC or object deletion is performed. Only trusted internal callers supply identities.
"""
from atlas.coordination import guarded
from pathlib import Path
import tempfile
from atlas.metadata import Conflict,record
from atlas.models import Transaction,CommitRecord
from atlas.snapshots import SnapshotEngine,Prepared
from atlas.parquet_storage import IntegrityError

class Transactions:
    def __init__(self,catalog,objects=None):
        self.cat=catalog;self.conn=catalog.conn
        self.snapshots=SnapshotEngine(catalog,objects)
    def _locked(self,cur,tx):
        t=self.cat._table(cur,tx.table_id,True)
        cur.execute("SELECT *,expires_at<=clock_timestamp() AS expired FROM atlas.transactions WHERE id=%s AND owner_subject=%s FOR UPDATE",(tx.id,self.cat.owner))
        row=cur.fetchone()
        if row is None:raise Conflict("Transaction unavailable")
        return t,row
    def _transition(self,cur,tx,state):
        cur.execute("UPDATE atlas.transactions SET state=%s WHERE id=%s",(state,tx.id))
        self.cat._audit(cur,tx.table_id,"transaction."+state.lower(),{"transaction_id":str(tx.id)})
    def recover(self,txid):
        tx=self.cat.get_transaction(txid)
        if tx.state=="COMMITTED":return self.cat.get_commit(tx.id)
        return tx
    def abort(self,txid):
        tx=self.cat.get_transaction(txid)
        with self.conn.transaction(),self.cat._cur() as cur:
            _,row=self._locked(cur,tx)
            if row["state"]=="COMMITTED":raise Conflict("Committed transaction cannot be aborted")
            if row["state"] in ("OPEN","STAGED"):
                self._transition(cur,tx,"EXPIRED" if row["expired"] else "ABORTED")
        return self.cat.get_transaction(txid)
    def expire(self,txid):
        tx=self.cat.get_transaction(txid)
        with self.conn.transaction(),self.cat._cur() as cur:
            _,row=self._locked(cur,tx)
            if row["state"] in ("OPEN","STAGED") and row["expired"]:self._transition(cur,tx,"EXPIRED")
        return self.cat.get_transaction(txid)
    def _check(self,cur,tx,t,row):
        if row["state"]=="COMMITTED":return "COMMITTED"
        if row["state"] not in ("OPEN","STAGED"):return row["state"]
        if row["expired"]:
            self._transition(cur,tx,"EXPIRED");return "EXPIRED"
        if t.revision!=tx.base_revision or t.current_snapshot_id!=tx.base_snapshot_id:
            self._transition(cur,tx,"CONFLICTED");return "CONFLICTED"
        return row["state"]
    @guarded(by_transaction=True)
    def commit(self,txid,*,atomic_hook=None):
        tx=self.cat.get_transaction(txid)
        # Persist terminal outcomes before raising; never roll back a conflict marker.
        with self.conn.transaction(),self.cat._cur() as cur:
            t,row=self._locked(cur,tx);state=self._check(cur,tx,t,row)
        if state=="COMMITTED":return self.cat.get_commit(txid)
        if state!="STAGED" or tx.operation!="append":raise Conflict("Cannot commit: "+state)
        try:
            p,files=self.snapshots.reconstruct_prepared(txid)
            with tempfile.TemporaryDirectory() as tmp:
                for f in files:self.snapshots.objects.download_verified(f,Path(tmp)/"verify.parquet")
        except Exception:
            # A competing commit may have completed while verification was running.
            if self.cat.get_transaction(txid).state=="COMMITTED":return self.cat.get_commit(txid)
            raise
        result=None
        with self.conn.transaction(),self.cat._cur() as cur:
            t,row=self._locked(cur,tx);state=self._check(cur,tx,t,row)
            if state=="STAGED":
                cur.execute("SELECT * FROM atlas.snapshot_preparations WHERE transaction_id=%s",(tx.id,))
                if record(Prepared,cur.fetchone())!=p:raise IntegrityError("Preparation changed")
                if p.schema_id!=t.current_schema_id:raise IntegrityError("Schema changed")
                # Reconcile exact ordered references under lock; no object-store calls here.
                cur.execute("SELECT mf.file_id FROM atlas.prepared_manifests pm JOIN atlas.manifest_files mf ON mf.table_id=pm.table_id AND mf.manifest_id=pm.manifest_id WHERE pm.transaction_id=%s ORDER BY pm.ordinal,mf.ordinal",(tx.id,))
                if [r["file_id"] for r in cur.fetchall()]!=[f.id for f in files]:raise IntegrityError("File inventory changed")
                cur.execute("INSERT INTO atlas.snapshots(id,table_id,revision,parent_id,schema_id,operation,row_count) VALUES (%s,%s,%s,%s,%s,'append',%s) RETURNING committed_at",(p.snapshot_id,p.table_id,p.revision,p.parent_id,p.schema_id,p.row_count))
                at=cur.fetchone()["committed_at"]
                cur.execute("INSERT INTO atlas.snapshot_manifests(table_id,snapshot_id,manifest_id,ordinal) SELECT table_id,%s,manifest_id,ordinal FROM atlas.prepared_manifests WHERE transaction_id=%s",(p.snapshot_id,tx.id))
                cur.execute("INSERT INTO atlas.commit_records(transaction_id,table_id,snapshot_id,revision,committed_at) VALUES (%s,%s,%s,%s,%s) RETURNING *",(tx.id,p.table_id,p.snapshot_id,p.revision,at))
                result=record(CommitRecord,cur.fetchone())
                cur.execute("UPDATE atlas.tables SET revision=%s,current_snapshot_id=%s WHERE id=%s AND revision=%s AND current_snapshot_id=%s",(p.revision,p.snapshot_id,p.table_id,p.base_revision,p.parent_id))
                if cur.rowcount!=1:raise IntegrityError("Compare-and-swap failed")
                # Deadline checked at publication, not only at initial validation.
                cur.execute("UPDATE atlas.transactions SET state='COMMITTED' WHERE id=%s AND state='STAGED' AND expires_at>clock_timestamp()", (tx.id,))
                if cur.rowcount!=1:raise Conflict("Transaction expired during publication; retry to persist expiry")
                self.cat._audit(cur,p.table_id,"transaction.commit",{"transaction_id":str(tx.id),"snapshot_id":str(p.snapshot_id),"revision":p.revision,"rows":p.row_count})
                if atomic_hook is not None:atomic_hook(cur,result)
        if result:return result
        if state=="COMMITTED":return self.cat.get_commit(txid)
        raise Conflict("Cannot commit: "+state)
