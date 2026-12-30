"""Independent raw catalog and object audit; no Atlas snapshot/query implementation used for verification.
Run with --archive to emit a tar archive of verified registered objects on stdout.
"""
import argparse,hashlib,io,json,os,sys,tarfile,tempfile
from pathlib import Path
import duckdb,psycopg
from atlas.parquet_storage import Objects
from atlas.connections import db
from atlas.metadata import Catalog
from atlas.query import QueryEngine
EXPECTED=[10000,100000,1000000]
def main():
    parser=argparse.ArgumentParser();parser.add_argument("--archive",action="store_true");parser.add_argument("--restore",action="store_true");a=parser.parse_args()
    name=os.environ.get("ATLAS_ACCEPTANCE_DB","atlas_dev");bucket=os.environ.get("ATLAS_ACCEPTANCE_BUCKET","atlas-warehouse")
    c=psycopg.connect(host=os.environ["ATLAS_DB_HOST"],dbname=name,user="atlas_dev",password=os.environ["ATLAS_DB_PASSWORD"],autocommit=True)
    o=Objects(bucket=bucket)
    if a.restore:
        assert name.startswith("atlas_test_") and bucket.startswith("atlas-storage-test-")
        o.ensure()
        with tarfile.open(fileobj=sys.stdin.buffer,mode="r|") as tar:
            for member in tar:
                assert member.isfile() and member.name.startswith("tables/") and ".." not in member.name
                with tempfile.TemporaryDirectory() as tmp:
                    p=Path(tmp)/"obj";p.write_bytes(tar.extractfile(member).read());o.put_once(member.name,p)
    counts=[];inventory={}
    with c, duckdb.connect(config={"threads":"1","memory_limit":"128MB"}) as q:
        for rel in ("data_files","manifests","snapshot_preparations","schema_documents"):
            for path,h,n in c.execute("SELECT path,sha256,bytes FROM atlas."+rel):
                assert path not in inventory;inventory[path]=(h,n)
        listing={x["Key"] for page in o.client.get_paginator("list_objects_v2").paginate(Bucket=bucket,Prefix="tables/") for x in page.get("Contents",[])}
        assert listing==set(inventory),(listing-set(inventory),set(inventory)-listing)
        out=tarfile.open(fileobj=sys.stdout.buffer,mode="w|") if a.archive else None
        try:
            for key,(h,n) in sorted(inventory.items()):
                body=o.client.get_object(Bucket=bucket,Key=key)["Body"]
                try:b=body.read()
                finally:body.close()
                assert len(b)==n and hashlib.sha256(b).hexdigest()==h
                if key.endswith(".json"):
                    d=json.loads(b);assert d["format_version"]==1 and json.dumps(d,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False).encode()==b
                if out:
                    m=tarfile.TarInfo(key);m.size=n;out.addfile(m,io.BytesIO(b))
            tables=c.execute("""SELECT t.id,t.current_snapshot_id,t.revision,s.row_count,d.owner_subject FROM atlas.tables t JOIN atlas.snapshots s ON s.id=t.current_snapshot_id JOIN atlas.datasets d ON d.id=t.dataset_id WHERE d.owner_subject LIKE 'atlas-storage-benchmark-%' ORDER BY s.row_count""").fetchall()
            assert [r[3] for r in tables]==EXPECTED
            for tid,sid,rev,n,owner in tables:
                assert rev==1
                fs=c.execute("""SELECT f.path,f.rows FROM atlas.snapshot_manifests sm JOIN atlas.manifest_files mf ON sm.manifest_id=mf.manifest_id JOIN atlas.data_files f ON f.id=mf.file_id WHERE sm.snapshot_id=%s ORDER BY sm.ordinal,mf.ordinal""",(sid,)).fetchall()
                with tempfile.TemporaryDirectory() as tmp:
                    paths=[]
                    for i,(key,rows) in enumerate(fs):
                        response=o.client.get_object(Bucket=bucket,Key=key);body=response["Body"]
                        try:b=body.read()
                        finally:body.close()
                        assert hashlib.sha256(b).hexdigest()==inventory[key][0]
                        p=Path(tmp)/f"{i}.parquet";p.write_bytes(b);paths.append(str(p))
                    result=q.execute("""SELECT count(*),count(DISTINCT f_1),min(f_1),max(f_1),sum(f_3),count(*) FILTER (WHERE f_1 IS NULL OR f_2 IS DISTINCT FROM CASE f_1%5 WHEN 0 THEN 'North' WHEN 1 THEN 'South' WHEN 2 THEN 'East' WHEN 3 THEN 'West' ELSE 'Central' END OR f_3 IS DISTINCT FROM CAST(f_1%1000 AS DOUBLE)) FROM read_parquet(?)""",[paths]).fetchone()
                    assert result==(n,n,0,n-1,n//1000*499500.0,0),result
                assert c.execute("SELECT row_count FROM atlas.snapshots WHERE table_id=%s AND revision=0",(tid,)).fetchone()==(0,)
                if a.restore:
                    assert QueryEngine(Catalog(c,owner),o).execute(tid,{"aggregates":[{"op":"count","alias":"n"}]})["rows"]==[[n]]
                counts.append({"table_id":str(tid),"snapshot_id":str(sid),"rows":n,"unique":n,"sum":result[4],"mismatches":0,"files":len(fs)})
            assert c.execute("SELECT count(*) FROM atlas.commit_records").fetchone()==(3,)
            print(json.dumps({"database":name,"registered_objects":len(inventory),"bytes":sum(n for _,n in inventory.values()),"rows":sum(r["rows"] for r in counts),"tables":counts,"restore_engine_queries":a.restore}),file=sys.stderr if a.archive else sys.stdout,flush=True)
        finally:
            if out:out.close()
if __name__=="__main__":main()
