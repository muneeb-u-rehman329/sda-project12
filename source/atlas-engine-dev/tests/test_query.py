import pytest
from datetime import timedelta
from test_parquet_storage import env,ctx,rows
from atlas.metadata import Catalog,NotFound
from atlas.parquet_storage import ParquetStager,IntegrityError
from atlas.transactions import Transactions
from atlas.query import QueryEngine,QueryLimit,QueryTimeout,SLOTS,compile_query

def publish(cat,t,tx,o,n):
    ParquetStager(cat,o).stage(tx.id,rows(n),file_rows=8)
    e=Transactions(cat,o);e.snapshots.prepare(tx.id);return e.commit(tx.id)

@pytest.fixture
def ready(ctx):
    c,cat,t,tx,o=ctx
    commit=publish(cat,t,tx,o,24)
    return c,cat,t,tx,o,commit,QueryEngine(cat,o)

def test_projection_sort_pagination(ready):
    c,cat,t,tx,o,r,q=ready
    a=q.execute(t.id,{"select":["id","amount"],"sort":[{"column":"id","direction":"desc"}],"limit":4})
    assert a["rows"]==[[23,11.5],[22,11.0],[21,10.5],[20,10.0]] and a["has_more"]
    b=q.execute(t.id,{"select":["id","amount"],"sort":[{"column":"id","direction":"desc"}],"limit":4,"offset":4},snapshot_id=a["snapshot_id"])
    assert [x[0] for x in b["rows"]]==[19,18,17,16]

def test_filter(ready):
    c,cat,t,tx,o,r,q=ready
    a=q.execute(t.id,{"select":["id"],"filters":[{"column":"id","op":"gte","value":20},{"column":"region","op":"not_null"}]})
    assert a["rows"]==[[21],[23]]

def test_in_and_null(ready):
    c,cat,t,tx,o,r,q=ready
    a=q.execute(t.id,{"select":["id"],"filters":[{"column":"id","op":"in","value":[0,1,2,3]},{"column":"region","op":"is_null"}]})
    assert a["rows"]==[[0],[2]]

def test_aggregate(ready):
    c,cat,t,tx,o,r,q=ready
    a=q.execute(t.id,{"aggregates":[{"op":"count","alias":"n"},{"op":"sum","column":"amount","alias":"total"},{"op":"count_distinct","column":"id","alias":"unique"},{"op":"avg","column":"amount","alias":"mean"}]})
    assert a["rows"]==[[24,138.0,24,5.75]]

def test_group(ready):
    c,cat,t,tx,o,r,q=ready
    a=q.execute(t.id,{"group_by":["region"],"aggregates":[{"op":"count","alias":"n"}]})
    assert a["rows"]==[["North",12],[None,12]]

def test_historical(ready):
    c,cat,t,tx,o,r,q=ready
    x=cat.begin(t.id,"append","second",{});publish(cat,t,x,o,9)
    spec={"aggregates":[{"op":"count","alias":"n"}]}
    assert q.execute(t.id,spec)["rows"]==[[33]]
    assert q.execute(t.id,spec,revision=1)["rows"]==[[24]]
    assert q.execute(t.id,spec,snapshot_id=r.snapshot_id)["rows"]==[[24]]
    assert q.execute(t.id,spec,as_of=r.committed_at)["rows"]==[[24]]
    assert q.execute(t.id,spec,revision=0)["rows"]==[[0]]
    with pytest.raises(NotFound):q.execute(t.id,spec,as_of=cat.get_snapshot(t.id,t.current_snapshot_id).committed_at-timedelta(seconds=1))

def test_staged_invisible(ctx):
    c,cat,t,tx,o=ctx;ParquetStager(cat,o).stage(tx.id,rows(5))
    Transactions(cat,o).snapshots.prepare(tx.id)
    assert QueryEngine(cat,o).execute(t.id,{"aggregates":[{"op":"count","alias":"n"}]})["rows"]==[[0]]

def test_owner(ready):
    c,cat,t,tx,o,r,q=ready
    with pytest.raises(NotFound):QueryEngine(Catalog(c,"stranger"),o).execute(t.id,{})

@pytest.mark.parametrize("spec",[
 {"sql":"SELECT * FROM read_csv('/etc/passwd')"},
 {"select":["id; DROP TABLE"]},
 {"filters":[{"column":"id","op":"eq OR 1=1","value":1}]},
 {"filters":[{"column":"id","op":"eq","value":"1 OR 1=1"}]},
 {"aggregates":[{"op":"read_csv","alias":"x"}]},
 {"sort":[{"column":"id","direction":"desc; select 1"}]},
 {"limit":1001},{"limit":True},{"offset":-1},
 {"select":["id","id"]},{"group_by":["id"]},
 {"aggregates":[{"op":"sum","column":"region","alias":"s"}]},
 {"filters":[{"column":"id","op":"in","value":[]}]},
])
def test_invalid_spec(ctx,spec):
    c,cat,t,tx,o=ctx
    with pytest.raises(ValueError):QueryEngine(cat,o).execute(t.id,spec)

def test_injection_literal(ready):
    c,cat,t,tx,o,r,q=ready
    assert q.execute(t.id,{"select":["id"],"filters":[{"column":"region","op":"eq","value":"North' OR 1=1 --"}]})["rows"]==[]

def test_alias_is_not_sql(ready):
    c,cat,t,tx,o,r,q=ready
    label="x; DROP TABLE"
    assert q.execute(t.id,{"aggregates":[{"op":"count","alias":label}]})["columns"]==[label]

def test_missing_data(ready):
    c,cat,t,tx,o,r,q=ready
    f=q.engine.reconstruct_committed(t.id)[0];o.client.delete_object(Bucket=o.bucket,Key=f.path)
    with pytest.raises(IntegrityError):q.execute(t.id,{})

def test_corrupt_data(ready):
    c,cat,t,tx,o,r,q=ready
    f=q.engine.reconstruct_committed(t.id)[0];o.client.put_object(Bucket=o.bucket,Key=f.path,Body=b"corrupted")
    with pytest.raises(IntegrityError):q.execute(t.id,{})

def test_scan_bound(ready,monkeypatch):
    c,cat,t,tx,o,r,q=ready
    monkeypatch.setattr("atlas.query.MAX_SCAN_BYTES",1)
    with pytest.raises(QueryLimit):q.execute(t.id,{})

def test_result_bound(ready,monkeypatch):
    c,cat,t,tx,o,r,q=ready
    monkeypatch.setattr("atlas.query.MAX_RESULT_BYTES",5)
    with pytest.raises(QueryLimit):q.execute(t.id,{})

def test_capacity(ctx):
    c,cat,t,tx,o=ctx
    assert SLOTS.acquire(False)
    try:
        with pytest.raises(QueryLimit):QueryEngine(cat,o).execute(t.id,{})
    finally:SLOTS.release()

def test_deadline(ready):
    c,cat,t,tx,o,r,q=ready
    with pytest.raises(QueryTimeout):q.execute(t.id,{},timeout=0.000001)
    assert q.execute(t.id,{"limit":1})["rows"]

def test_invalid_historical_selectors(ctx):
    c,cat,t,tx,o=ctx;q=QueryEngine(cat,o)
    with pytest.raises(ValueError):q.execute(t.id,{},revision=0,as_of="2026-01-01T00:00:00Z")
    with pytest.raises(ValueError):q.execute(t.id,{},as_of="2026-01-01")
    with pytest.raises(NotFound):q.execute(t.id,{},revision=999)

def test_duckdb_boundary(tmp_path):
    from atlas.query import open_query_connection
    import duckdb
    with open_query_connection(str(tmp_path)) as q:
        with pytest.raises(duckdb.Error):q.execute("SELECT * FROM read_csv('/etc/passwd')")
        with pytest.raises(duckdb.Error):q.execute("SET enable_external_access=true")
        with pytest.raises(duckdb.Error):q.execute("ATTACH '/tmp/atlas-outside.db' AS outside")

def test_pushdown(ready,tmp_path):
    from atlas.query import open_query_connection
    c,cat,t,tx,o,r,q=ready
    paths=[]
    for i,f in enumerate(q.engine.reconstruct_committed(t.id)):
        p=tmp_path/f'{i}.parquet';o.download_verified(f,p);paths.append(str(p))
    plan=compile_query({'select':['id'],'filters':[{'column':'id','op':'gte','value':20}]},cat.columns(t.id),paths)
    with open_query_connection(str(tmp_path)) as d:
        explain=d.execute('EXPLAIN '+plan.sql,list(plan.args)).fetchone()[1]
        assert 'READ_PARQUET' in explain and 'Filters:' in explain and 'f_1>=20' in explain and 'Projections: f_1' in explain,explain

def test_snapshot_pinned_during_append(ready,monkeypatch):
    c,cat,t,tx,o,r,q=ready
    original=o.download_verified;once=False
    def download(*args):
        nonlocal once
        if not once:
            once=True
            from test_parquet_storage import connect
            with connect(c.info.dbname) as other:
                newcat=Catalog(other,cat.owner);x=newcat.begin(t.id,'append','during-read',{})
                publish(newcat,t,x,o,5)
        return original(*args)
    monkeypatch.setattr(o,'download_verified',download)
    spec={'aggregates':[{'op':'count','alias':'n'}]}
    assert q.execute(t.id,spec)['rows']==[[24]]
    assert q.execute(t.id,spec)['rows']==[[29]]

def test_prepared_id_unavailable(ctx):
    c,cat,t,tx,o=ctx
    ParquetStager(cat,o).stage(tx.id,rows(5));p=Transactions(cat,o).snapshots.prepare(tx.id)
    with pytest.raises(NotFound):QueryEngine(cat,o).execute(t.id,{},snapshot_id=p.snapshot_id)
