"""Cooperative PostgreSQL session fences; exclusive collection only in disposable environments."""
from contextlib import contextmanager
from functools import wraps
from uuid import uuid4
from atlas.metadata import Conflict

@contextmanager
def table_guard(conn,tid,exclusive=False):
    suffix="" if exclusive else "_shared"
    key="atlas-maintenance:"+str(tid)
    if not conn.autocommit:raise ValueError("Autocommit connection required")
    ok=conn.execute("SELECT pg_try_advisory_lock"+suffix+"(hashtextextended(%s,0))",(key,)).fetchone()[0]
    if not ok:raise Conflict("Table maintenance fence busy")
    try:yield
    finally:
        if not conn.closed:
            conn.execute("SELECT pg_advisory_unlock"+suffix+"(hashtextextended(%s,0))",(key,))

def guarded(by_transaction=False):
    def decorate(fn):
        @wraps(fn)
        def wrapped(self,identifier,*args,**kwargs):
            cat=getattr(self,"cat",None) or getattr(self,"catalog",None)
            tid=cat.get_transaction(identifier).table_id if by_transaction else identifier
            cat.get_table(tid)
            with table_guard(cat.conn,tid):return fn(self,identifier,*args,**kwargs)
        return wrapped
    return decorate

class Reader:
    def __init__(self,cat,tid,sid,ttl=60):
        if type(ttl) is not int or not 1<=ttl<=120:raise ValueError("Invalid lease TTL")
        self.cat=cat;self.tid=tid;self.sid=sid;self.ttl=ttl;self.id=uuid4();self.fence=uuid4()
    def __enter__(self):
        self.guard=table_guard(self.cat.conn,self.tid);self.guard.__enter__()
        try:
            self.cat.get_snapshot(self.tid,self.sid)
            self.cat.conn.execute("INSERT INTO atlas.reader_leases(id,table_id,snapshot_id,owner_subject,expires_at,fence) VALUES (%s,%s,%s,%s,clock_timestamp()+make_interval(secs=>%s),%s)",(self.id,self.tid,self.sid,self.cat.owner,self.ttl,self.fence))
        except BaseException:
            self.guard.__exit__(None,None,None);raise
        return self
    def check(self):
        row=self.cat.conn.execute("SELECT 1 FROM atlas.reader_leases WHERE id=%s AND fence=%s AND owner_subject=%s AND expires_at>clock_timestamp()",(self.id,self.fence,self.cat.owner)).fetchone()
        if not row:raise Conflict("Reader lease lost")
    def renew(self):
        if self.cat.conn.execute("UPDATE atlas.reader_leases SET expires_at=clock_timestamp()+make_interval(secs=>%s) WHERE id=%s AND fence=%s AND expires_at>clock_timestamp()",(self.ttl,self.id,self.fence)).rowcount!=1:raise Conflict("Reader lease lost")
    def __exit__(self,*exc):
        try:
            if not self.cat.conn.closed:self.cat.conn.execute("DELETE FROM atlas.reader_leases WHERE id=%s AND fence=%s",(self.id,self.fence))
        finally:self.guard.__exit__(*exc)
