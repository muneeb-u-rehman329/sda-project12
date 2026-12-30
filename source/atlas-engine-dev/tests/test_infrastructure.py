"""Real services only. Smoke schema/bucket are not ATF-1 metadata."""
import hashlib
import io
import os
import socket
import tempfile
import uuid
from pathlib import Path

import duckdb
import pytest
from minio import Minio
from minio.error import S3Error
from atlas.connections import db, storage

BUCKET = "atlas-smoke"
MARKER = "phase02a-persistence-marker"
PAYLOAD = b"atlas-isolated-phase02a-v1"

@pytest.fixture(scope="session", autouse=True)
def infrastructure():
    with db() as c:
        c.execute("CREATE SCHEMA IF NOT EXISTS atlas_smoke")
        c.execute("CREATE TABLE IF NOT EXISTS atlas_smoke.markers (id text PRIMARY KEY, value text NOT NULL)")
    s=storage()
    if not s.bucket_exists(BUCKET):
        s.make_bucket(BUCKET)

def test_postgres_identity():
    with db() as c:
        assert c.execute("SELECT current_database(), current_user").fetchone()==("atlas_dev","atlas_dev")

def test_commit_visibility():
    k=str(uuid.uuid4())
    with db() as c:
        c.execute("INSERT INTO atlas_smoke.markers VALUES (%s,%s)",(k,"committed"))
    with db() as c:
        assert c.execute("SELECT value FROM atlas_smoke.markers WHERE id=%s",(k,)).fetchone()==("committed",)
        c.execute("DELETE FROM atlas_smoke.markers WHERE id=%s",(k,))

def test_rollback_visibility():
    k=str(uuid.uuid4())
    with db() as c:
        c.execute("INSERT INTO atlas_smoke.markers VALUES (%s,%s)",(k,"rollback"))
        c.rollback()
    with db() as c:
        assert c.execute("SELECT value FROM atlas_smoke.markers WHERE id=%s",(k,)).fetchone() is None

def test_unique_constraint():
    k=str(uuid.uuid4())
    with db() as c:
        c.execute("INSERT INTO atlas_smoke.markers VALUES (%s,%s)",(k,"first"))
        with pytest.raises(Exception) as e:
            c.execute("INSERT INTO atlas_smoke.markers VALUES (%s,%s)",(k,"second"))
        assert e.value.sqlstate=="23505"
        c.rollback()

def test_uncommitted_write_is_invisible():
    k=str(uuid.uuid4())
    with db() as writer, db() as reader:
        writer.execute("INSERT INTO atlas_smoke.markers VALUES (%s,%s)",(k,"pending"))
        assert reader.execute("SELECT value FROM atlas_smoke.markers WHERE id=%s",(k,)).fetchone() is None
        writer.rollback()

def test_object_roundtrip_checksum():
    s=storage();key="smoke/"+str(uuid.uuid4())
    try:
        s.put_object(BUCKET,key,io.BytesIO(PAYLOAD),len(PAYLOAD))
        assert s.stat_object(BUCKET,key).size==len(PAYLOAD)
        r=s.get_object(BUCKET,key)
        try: assert hashlib.sha256(r.read()).digest()==hashlib.sha256(PAYLOAD).digest()
        finally:r.close();r.release_conn()
    finally:s.remove_object(BUCKET,key)

def test_object_missing():
    with pytest.raises(S3Error) as e:
        storage().stat_object(BUCKET,"missing/"+str(uuid.uuid4()))
    assert e.value.code in {"NoSuchKey","NoSuchObject","NotFound"}

def test_parquet_roundtrip():
    s=storage();key="smoke/"+str(uuid.uuid4())+".parquet"
    with tempfile.TemporaryDirectory() as tmp:
        src=Path(tmp)/"source.parquet";dst=Path(tmp)/"restored.parquet"
        with duckdb.connect(config={"threads":"1","memory_limit":"128MB"}) as c:
            c.execute("COPY (SELECT i AS id, i*3 AS value FROM range(10000) t(i)) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",[str(src)])
            content=src.read_bytes()
            try:
                s.put_object(BUCKET,key,io.BytesIO(content),len(content))
                r=s.get_object(BUCKET,key)
                try:dst.write_bytes(r.read())
                finally:r.close();r.release_conn()
                assert hashlib.sha256(dst.read_bytes()).digest()==hashlib.sha256(content).digest()
                assert c.execute("SELECT count(*),count(DISTINCT id),sum(value) FROM read_parquet(?)",[str(dst)]).fetchone()==(10000,10000,149985000)
            finally:s.remove_object(BUCKET,key)

def test_isolated_dns():
    assert socket.gethostbyname("postgres") and socket.gethostbyname("storage")
    for alias in ("openlakehouse-postgres","openlakehouse-minio","polaris-durable","sara-livekit-stage"):
        with pytest.raises(socket.gaierror):socket.gethostbyname(alias)

def test_runner_is_nonroot_and_readonly():
    assert os.getuid()==10001
    with pytest.raises(OSError):
        Path("/app/forbidden-write").write_text("test")

def test_write_persistence_marker():
    with db() as c:
        c.execute("INSERT INTO atlas_smoke.markers VALUES (%s,%s) ON CONFLICT(id) DO NOTHING",(MARKER,PAYLOAD.decode()))
    s=storage()
    s.put_object(BUCKET,MARKER,io.BytesIO(PAYLOAD),len(PAYLOAD))
