from datetime import date,datetime,timezone
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import pytest
from test_parquet_storage import env,ctx,rows,connect
from atlas.metadata import Catalog,Conflict,NotFound
from atlas.models import FieldSpec,LogicalType
from atlas.parquet_storage import ParquetStager,IntegrityError
from atlas.transactions import Transactions
from atlas.schema import SchemaEngine
from atlas.query import QueryEngine

def publish(cat,t,tx,o,rs):
    ParquetStager(cat,o).stage(tx.id,rs)
    e=Transactions(cat,o);e.snapshots.prepare(tx.id);return e.commit(tx.id)

@pytest.fixture
def ready(ctx):
    c,cat,t,tx,o=ctx;r=publish(cat,t,tx,o,rows(24))
    return c,cat,t,tx,o,r,SchemaEngine(cat,o)

def test_full_evolution(ready):
    c,cat,t,tx,o,r,e=ready
    original=e.engine.reconstruct_committed(t.id)
    changes=[{"op":"rename","name":"id","new_name":"order_id"},{"op":"drop","name":"region"},{"op":"add","name":"region","type":"utf8"},{"op":"widen","name":"order_id","type":"double"}]
    a=e.evolve(t.id,changes,"change",expected_revision=1)
    assert a==e.evolve(t.id,changes,"change",expected_revision=1)
    assert cat.get_table(t.id).revision==2
    cols=cat.columns(t.id);assert [(x.name,x.field_id,x.logical_type) for x in cols]==[("order_id",1,"double"),("amount",3,"double"),("region",4,"utf8")]
    assert e.engine.reconstruct_committed(t.id)==original
    q=QueryEngine(cat,o)
    assert q.execute(t.id,{"select":["order_id","region"],"limit":2})["rows"]==[[0.0,None],[1.0,None]]
    assert q.execute(t.id,{"select":["id","region"],"limit":2},revision=1)["rows"]==[[0,None],[1,"North"]]
    x=cat.begin(t.id,"append","new",{})
    publish(cat,t,x,o,[{"order_id":24.5,"amount":12,"region":"New"}])
    assert q.execute(t.id,{"select":["order_id","region"],"sort":[{"column":"order_id","direction":"desc"}],"limit":2})["rows"]==[[24.5,"New"],[23.0,None]]
    assert q.execute(t.id,{"aggregates":[{"op":"count","alias":"n"},{"op":"count","column":"region","alias":"non_null"}]})["rows"]==[[25,1]]
    assert q.execute(t.id,{"select":["id"],"limit":1},revision=1)["rows"]==[[0]]
    assert cat.get_table(t.id).next_field_id==5
    with pytest.raises(Conflict):e.evolve(t.id,[{"op":"drop","name":"region"}],"change",expected_revision=1)

def test_empty_table(ctx):
    c,cat,t,tx,o=ctx;e=SchemaEngine(cat,o)
    a=e.evolve(t.id,[{"op":"add","name":"new","type":"int64"}],"empty")
    assert a.revision==1 and e.engine.reconstruct_committed(t.id)==()
    assert QueryEngine(cat,o).execute(t.id,{"aggregates":[{"op":"count","alias":"n"}]})["rows"]==[[0]]
    x=cat.begin(t.id,"append","after-empty",{})
    publish(cat,t,x,o,[{"id":1,"region":None,"amount":2,"new":3}])
    assert QueryEngine(cat,o).execute(t.id,{"select":["new"]})["rows"]==[[3]]

@pytest.mark.parametrize("changes",[
 [{"op":"add","name":"id","type":"utf8"}],
 [{"op":"rename","name":"id","new_name":"region"}],
 [{"op":"drop","name":"missing"}],
 [{"op":"widen","name":"amount","type":"int64"}],
 [{"op":"add","name":"x","type":"bad"}],
 [{"op":"add","name":"x","type":"int64","nullable":False}],
 [{"op":"drop","name":"id"},{"op":"drop","name":"amount"},{"op":"drop","name":"region"}],
])
def test_invalid_changes(ctx,changes):
    c,cat,t,tx,o=ctx
    with pytest.raises(ValueError):SchemaEngine(cat,o).evolve(t.id,changes,"invalid")
    assert cat.get_table(t.id).revision==0

def test_precision_guard(ctx):
    c,cat,t,tx,o=ctx
    publish(cat,t,tx,o,[{"id":2**53+1,"region":None,"amount":1}])
    with pytest.raises(ValueError,match="precision"):SchemaEngine(cat,o).evolve(t.id,[{"op":"widen","name":"id","type":"double"}],"unsafe")
    assert cat.get_table(t.id).revision==1

def test_date_widen(ctx):
    c,cat,t,tx,o=ctx;ds=cat.list_datasets()[0]
    t=cat.create_table(ds.id,"Dates",[FieldSpec("day",LogicalType.DATE,False)])
    x=cat.begin(t.id,"append","d",{})
    publish(cat,t,x,o,[{"day":date(2024,2,29)}])
    SchemaEngine(cat,o).evolve(t.id,[{"op":"widen","name":"day","type":"timestamp_utc"}],"w")
    v=QueryEngine(cat,o).execute(t.id,{"select":["day"]})["rows"][0][0]
    assert v==datetime(2024,2,29,tzinfo=timezone.utc)

def test_corrupt_schema(ready):
    c,cat,t,tx,o,r,e=ready
    e.evolve(t.id,[{"op":"add","name":"extra","type":"utf8"}],"x")
    sid=cat.get_table(t.id).current_schema_id
    path=c.execute("SELECT path FROM atlas.schema_documents WHERE schema_id=%s",(sid,)).fetchone()[0]
    o.client.put_object(Bucket=o.bucket,Key=path,Body=b"bad")
    with pytest.raises(IntegrityError):QueryEngine(cat,o).execute(t.id,{})

def test_missing_old_schema(ready):
    c,cat,t,tx,o,r,e=ready
    e.evolve(t.id,[{"op":"add","name":"extra","type":"utf8"}],"x")
    path=c.execute("SELECT path FROM atlas.schema_documents WHERE schema_id=%s",(t.current_schema_id,)).fetchone()[0]
    o.client.delete_object(Bucket=o.bucket,Key=path)
    with pytest.raises(IntegrityError):QueryEngine(cat,o).execute(t.id,{})

def test_schema_owner(ready):
    c,cat,t,tx,o,r,e=ready
    with pytest.raises(NotFound):SchemaEngine(Catalog(c,"stranger"),o).evolve(t.id,[{"op":"add","name":"extra","type":"utf8"}],"x")

def test_schema_concurrency(ready):
    c,cat,t,tx,o,r,e=ready;barrier=Barrier(2)
    def writer(i):
        with connect(c.info.dbname) as conn:
            z=SchemaEngine(Catalog(conn,cat.owner),o)
            original=z._check_files
            def synchronize(*args):
                original(*args);barrier.wait(timeout=10)
            z._check_files=synchronize
            try:return z.evolve(t.id,[{"op":"add","name":"new"+str(i),"type":"utf8"}],"compete"+str(i),expected_revision=1)
            except Conflict:return None
    with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(writer,range(2)))
    assert sum(x is not None for x in results)==1 and cat.get_table(t.id).revision==2
    assert len(cat.columns(t.id))==4
    assert dict(c.execute("SELECT state,count(*) FROM atlas.transactions WHERE table_id=%s AND operation='schema' GROUP BY state",(t.id,)).fetchall())=={"COMMITTED":1,"CONFLICTED":1}
    assert QueryEngine(cat,o).execute(t.id,{"aggregates":[{"op":"count","alias":"n"}]})["rows"]==[[24]]

def test_staged_append_conflicts_after_schema(ready):
    c,cat,t,tx,o,r,e=ready
    x=cat.begin(t.id,"append","stale",{});ParquetStager(cat,o).stage(x.id,rows(3))
    tr=Transactions(cat,o);tr.snapshots.prepare(x.id)
    e.evolve(t.id,[{"op":"add","name":"new","type":"utf8"}],"schema")
    with pytest.raises(Conflict):tr.commit(x.id)
    assert tr.recover(x.id).state=="CONFLICTED" and cat.get_snapshot(t.id).row_count==24

def test_atomic_rollback(ready,monkeypatch):
    c,cat,t,tx,o,r,e=ready
    original=cat._audit
    def audit(cur,table,action,detail):
        if action=="schema.commit":raise RuntimeError("injected failure")
        return original(cur,table,action,detail)
    monkeypatch.setattr(cat,"_audit",audit)
    with pytest.raises(RuntimeError):e.evolve(t.id,[{"op":"add","name":"new","type":"utf8"}],"rollback")
    assert cat.get_table(t.id).revision==1 and len(cat.columns(t.id))==3
    assert c.execute("SELECT count(*) FROM atlas.schema_versions WHERE table_id=%s",(t.id,)).fetchone()==(1,)
    monkeypatch.setattr(cat,"_audit",original)
    assert e.evolve(t.id,[{"op":"add","name":"new","type":"utf8"}],"rollback").revision==2

def test_concurrent_idempotent_schema(ready):
    c,cat,t,tx,o,r,e=ready;barrier=Barrier(2)
    def writer(_):
        with connect(c.info.dbname) as conn:
            z=SchemaEngine(Catalog(conn,cat.owner),o)
            original=z._check_files
            def synchronize(*args):
                original(*args);barrier.wait(timeout=10)
            z._check_files=synchronize
            return z.evolve(t.id,[{'op':'add','name':'extra','type':'int64'}],'same-schema',expected_revision=1)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures=[pool.submit(writer,i) for i in range(2)]
        errors=[];results=[]
        for f in futures:
            try:results.append(f.result())
            except Exception as e:errors.append(repr(e))
        assert not errors,errors
    assert results[0]==results[1] and cat.get_table(t.id).revision==2
    assert c.execute("SELECT count(*) FROM atlas.schema_versions WHERE table_id=%s",(t.id,)).fetchone()==(2,)
