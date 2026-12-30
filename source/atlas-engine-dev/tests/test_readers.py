import io,hashlib,json,os
from datetime import date,datetime,timezone
from uuid import uuid4
import pytest,pyarrow as pa,pyarrow.parquet as pq
from test_uploads import ctx
from test_ingestion_foundation import c
from atlas.readers import SourceReader,ParseError,csv_rows,jsonl_rows,parquet_rows,disk_spool,MAX_RECORD
from atlas.uploads import UploadGateway
from atlas.metadata import Catalog,NotFound
from atlas.parquet_storage import IntegrityError
from atlas.ingestion import CHUNK_BYTES
def upload(g,b,fmt):
    u=g.reserve("source."+fmt,fmt,len(b),hashlib.sha256(b).hexdigest(),uuid4().hex)
    for i in range(0,len(b),CHUNK_BYTES):
        x=b[i:i+CHUNK_BYTES];g.put_chunk(u.id,i//CHUNK_BYTES,io.BytesIO(x),len(x),hashlib.sha256(x).hexdigest())
    return g.finalize(u.id)
def blocks(b):return (b[i:i+1] for i in range(len(b)))
def test_csv(ctx):
    c,o,g=ctx;b='\ufeffid,name,note\r\n001,"علی","hello\r\nworld"\r\n9223372036854775807,"a,b","a""b"'.encode()
    s=upload(g,b,"csv")
    expected=[{"id":"001","name":"علی","note":"hello\r\nworld"},{"id":"9223372036854775807","name":"a,b","note":'a"b'}]
    assert list(SourceReader(g).rows(s.id))==expected
    assert list(csv_rows(blocks(b)))==expected
def test_delimiter(ctx):
    c,o,g=ctx;s=upload(g,b"a;b\n1;2\n","csv")
    assert list(SourceReader(g).rows(s.id,delimiter=";"))==[{"a":"1","b":"2"}]
def test_jsonl(ctx):
    c,o,g=ctx;b='{"id":9223372036854775807,"name":"علی","x":null}\n{"id":-9223372036854775808,"name":"😀","x":true}'.encode()
    s=upload(g,b,"jsonl");rows=list(SourceReader(g).rows(s.id))
    assert rows==list(jsonl_rows(blocks(b))) and rows[0]["id"]==2**63-1 and rows[1]["id"]==-2**63
@pytest.mark.parametrize("b",[b"a,a\n1,2",b"a,b\n1",b'a\n"unterminated',b"a\n\xff",b"a\n\x00",b"a\n"+b"x"*4097,b"a\n"+b"x"*(MAX_RECORD+1),b"a\n\n",b"",b" a\n1"])
def test_bad_csv(b):
    with pytest.raises(ParseError):list(csv_rows([b]))
@pytest.mark.parametrize("b",[b'{"a":1,"a":2}',b'{"a":9223372036854775808}',b'{"a":-9223372036854775809}',b'{"a":1e999}',b'{"a":NaN}',b'{"a":{}}',b'{"a":[]}',b'[]',b'{"a":"\\ud800"}',b'{"a":"\xff"}',b'{',b'\n',b'{"a":"'+b"x"*4097+b'"}',b'{"a":'+b"1"*100+b'}',b' '* (MAX_RECORD+1)])
def test_bad_jsonl(b):
    with pytest.raises(ParseError):list(jsonl_rows([b]))
def test_multiline_bound():
    b=b'a\n"'+(b"x"*4000+b"\n")*40+b'"'
    with pytest.raises(ParseError):list(csv_rows([b]))
def test_parquet(ctx,tmp_path):
    c,o,g=ctx;p=tmp_path/"x";data={"id":[2**63-1,-2**63],"name":["علی",None],"day":[date(2024,2,29),None],"at":pa.array([datetime(2024,2,29,tzinfo=timezone.utc),None],type=pa.timestamp("us",tz="UTC"))}
    t=pa.table(data);pq.write_table(t,p,compression="zstd",write_page_checksum=True)
    s=upload(g,p.read_bytes(),"parquet");assert list(SourceReader(g).rows(s.id))==t.to_pylist()
@pytest.mark.parametrize("kind",["nested","unsigned","nonfinite","oversized","large_group","gzip","bad_footer","truncated","bad_magic","wide"])
def test_bad_parquet(tmp_path,kind):
    p=tmp_path/"x";d={"a":[1]};kw={}
    if kind=="nested":d={"a":[[1]]}
    elif kind=="unsigned":d={"a":pa.array([1],type=pa.uint64())}
    elif kind=="nonfinite":d={"a":[float("inf")]}
    elif kind=="oversized":d={"a":["a"*4097]}
    elif kind=="large_group":d={"a":list(range(65537))}
    elif kind=="gzip":kw={"compression":"gzip"}
    elif kind=="wide":d={str(i):[i] for i in range(33)}
    pq.write_table(pa.table(d),p,**kw)
    if kind=="bad_footer":p.write_bytes(p.read_bytes()[:-8]+b"\xff"*4+b"PAR1")
    elif kind=="truncated":p.write_bytes(p.read_bytes()[:-3])
    elif kind=="bad_magic":p.write_bytes(b"FAIL"+p.read_bytes()[4:])
    with pytest.raises(ParseError):list(parquet_rows(p))
@pytest.mark.parametrize("fmt,b",[("csv",b"a\n1"),("jsonl",b'{"a":1}'),("parquet",b"PAR1invalid")])
def test_source_integrity(ctx,fmt,b):
    c,o,g=ctx;s=upload(g,b,fmt);x=g.status(s.upload_id)["chunks"][0]
    o.client.put_object(Bucket=o.bucket,Key=x.path,Body=b"z"*len(b))
    with pytest.raises(IntegrityError):list(SourceReader(g).rows(s.id))
def test_owner(ctx):
    c,o,g=ctx;s=upload(g,b"a\n1","csv")
    with pytest.raises(NotFound):list(SourceReader(UploadGateway(Catalog(c,"bob"),o)).rows(s.id))
def test_early_close(ctx):
    c,o,g=ctx;s=upload(g,b"a\n1\n2","csv");it=SourceReader(g).rows(s.id);assert next(it)=={"a":"1"};it.close()
    assert g.finalize(s.upload_id)==s
def test_spool_lock():
    with disk_spool():
        with pytest.raises(ParseError,match="busy"):
            with disk_spool():pass
def test_spool_required(monkeypatch):
    monkeypatch.delenv("ATLAS_READER_SPOOL",raising=False)
    with pytest.raises(ParseError):
        with disk_spool():pass

def test_unquoted_quote():
    with pytest.raises(ParseError):list(csv_rows([b'a\nx"y\n']))

def test_parquet_group_bytes(tmp_path):
    p=tmp_path/"large";pq.write_table(pa.table({"a":["x"*4096]*5000}),p,compression="zstd",use_dictionary=False)
    with pytest.raises(ParseError,match="group"):list(parquet_rows(p))

def test_parquet_page_checksum(tmp_path):
    p=tmp_path/"crc";pq.write_table(pa.table({"id":list(range(4096))}),p,compression="NONE",use_dictionary=False,write_page_checksum=True)
    col=pq.ParquetFile(p).metadata.row_group(0).column(0)
    with p.open("r+b") as f:
        f.seek(col.data_page_offset+col.total_compressed_size//2);x=f.read(1);f.seek(-1,1);f.write(bytes([x[0]^1]))
    with pytest.raises(ParseError):list(parquet_rows(p))
