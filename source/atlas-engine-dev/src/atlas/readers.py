"""Bounded readers for finalized ingestion sources. No publication or coercion."""
import csv,json,math,os,shutil,tempfile,struct,fcntl,re
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID
from datetime import timedelta
from decimal import Decimal, InvalidOperation
import pyarrow as pa
import pyarrow.parquet as pq
from atlas.metadata import NotFound
from atlas.parquet_storage import IntegrityError

MAX_RECORD=128*1024
MAX_FIELD=4096
MAX_COLUMNS=32
MAX_ROWS=10_000_000
MAX_FOOTER=4*1024**2
MAX_GROUP_BYTES=16*1024**2
MAX_DECODED=512*1024**2
MAX_GROUP_ROWS=65536
MAX_GROUPS=4096
MAX_SOURCE=256*1024**2
class ParseError(ValueError):pass

def text_value(s):
    if not isinstance(s,str) or "\x00" in s:raise ParseError("Invalid text")
    try:n=len(s.encode("utf-8"))
    except UnicodeError as e:raise ParseError("Invalid Unicode scalar") from e
    if n>MAX_FIELD:raise ParseError("Field byte limit exceeded")
    return s

def names_ok(names):
    if not 1<=len(names)<=MAX_COLUMNS or len(set(names))!=len(names):raise ParseError("Invalid or duplicate columns")
    for n in names:
        text_value(n)
        if not n or len(n)>128 or n.strip()!=n:raise ParseError("Invalid column name")

def lines(blocks):
    """Bound physical line size before decoding, including split UTF-8 sequences."""
    pending=bytearray()
    for block in blocks:
        start=0
        while start<len(block):
            end=block.find(b"\n",start)
            end=len(block) if end<0 else end+1
            if len(pending)+end-start>MAX_RECORD:raise ParseError("Physical record byte limit")
            pending.extend(block[start:end]);start=end
            if pending.endswith(b"\n"):
                yield bytes(pending);pending.clear()
    if pending:yield bytes(pending)

class CSVLines:
    def __init__(self,blocks):
        self.source=iter(lines(blocks));self.used=0;self.first=True;self.parts=[]
    def __iter__(self):return self
    def __next__(self):
        b=next(self.source);self.used+=len(b)
        if self.used>MAX_RECORD:raise ParseError("CSV logical record byte limit")
        try:s=b.decode("utf-8-sig" if self.first else "utf-8",errors="strict")
        except UnicodeError as e:raise ParseError("Invalid UTF-8") from e
        self.first=False
        if "\x00" in s:raise ParseError("NUL in CSV")
        self.parts.append(s)
        return s

def csv_rows(blocks,delimiter=","):
    if delimiter not in (",",";","\t","|"):raise ParseError("Unsupported delimiter")
    ls=CSVLines(blocks);r=csv.reader(ls,delimiter=delimiter,strict=True)
    # Python csv strict still accepts quotes inside unquoted fields. Validate the
    # complete bounded record with a linear, possessive grammar when quotes occur.
    d=re.escape(delimiter);field=r'(?:"(?:[^"]++|"")*+"|[^"\r\n'+d+r']*+)'
    grammar=re.compile(field+r'(?:'+d+field+r')*+(?:\r?\n|\r)?')
    def verify():
        if any('"' in part for part in ls.parts) and not grammar.fullmatch(''.join(ls.parts)):raise ParseError("Invalid CSV quote placement")
        ls.parts.clear()
    try:
        header=next(r,None)
        if header is None:raise ParseError("Missing CSV header")
        verify();names_ok(header)
        for ordinal in range(1,MAX_ROWS+2):
            ls.used=0
            row=next(r,None)
            if row is None:return
            verify()
            if ordinal>MAX_ROWS:raise ParseError("Row limit exceeded")
            if len(row)!=len(header):raise ParseError("CSV column count mismatch")
            yield dict(zip(header,map(text_value,row)))
    except csv.Error as e:raise ParseError("Malformed CSV quoting or field") from e

def pairs(items):
    d={}
    for k,v in items:
        if k in d:raise ParseError("Duplicate JSON key")
        d[k]=v
    return d
def integer(s):
    # Avoid huge integer conversion; exact signed int64.
    if len(s)>20:raise ParseError("Integer outside int64")
    v=int(s)
    if not -(2**63)<=v<2**63:raise ParseError("Integer outside int64")
    return v
def floating(s):
    v=float(s)
    if not math.isfinite(v):raise ParseError("Nonfinite number")
    return v
def invalid_constant(s):raise ParseError("Nonfinite JSON constant")
def exact_float(s):
    try:return Decimal(s)
    except InvalidOperation as e:raise ParseError("Invalid decimal token") from e
def jsonl_rows(blocks,*,exact_numbers=False):
    for n,b in enumerate(lines(blocks),1):
        if n>MAX_ROWS:raise ParseError("Row limit exceeded")
        try:
            row=json.loads(b.decode("utf-8"),object_pairs_hook=pairs,parse_int=integer,parse_float=exact_float if exact_numbers else floating,parse_constant=invalid_constant)
        except (UnicodeError,json.JSONDecodeError,RecursionError) as e:raise ParseError("Malformed JSONL record") from e
        if not isinstance(row,dict):raise ParseError("JSONL record must be object")
        names_ok(list(row))
        for v in row.values():
            if isinstance(v,str):text_value(v)
            elif v is not None and type(v) not in (int,float,bool) and not (exact_numbers and isinstance(v,Decimal)):raise ParseError("Nested JSON unsupported")
        yield row

@contextmanager
def disk_spool():
    root=os.environ.get("ATLAS_READER_SPOOL")
    if not root:raise ParseError("Dedicated disk spool required")
    p=Path(root)
    if not p.is_dir() or p.is_symlink():raise ParseError("Invalid spool directory")
    # One spool per configured shared directory, including across processes.
    with (p/".reader.lock").open("a+b") as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as e:raise ParseError("Reader spool busy") from e
        if shutil.disk_usage(p).free<1024**3:raise ParseError("Insufficient spool disk")
        with tempfile.TemporaryDirectory(prefix="reader-",dir=p) as tmp:yield Path(tmp)/"source.parquet"

def supported_type(t):
    return (pa.types.is_boolean(t) or pa.types.is_signed_integer(t) or pa.types.is_float32(t) or pa.types.is_float64(t)
        or pa.types.is_string(t) or pa.types.is_date32(t) or (pa.types.is_timestamp(t) and t.tz=="UTC" and t.unit in ("s","ms","us")))

def parquet_rows(path):
    size=path.stat().st_size
    if not 12<=size<=MAX_SOURCE:raise ParseError("Parquet size outside bounds")
    with path.open("rb") as f:
        if f.read(4)!=b"PAR1":raise ParseError("Invalid Parquet magic")
        f.seek(-8,2);foot,magic=struct.unpack("<I4s",f.read(8))
        if magic!=b"PAR1" or not 0<foot<=min(MAX_FOOTER,size-12):raise ParseError("Invalid Parquet footer")
    try:
        pf=pq.ParquetFile(path,memory_map=False,pre_buffer=False,thrift_string_size_limit=MAX_FOOTER,thrift_container_size_limit=100000,page_checksum_verification=True)
        schema=pf.schema_arrow;names_ok(schema.names)
        if any(not supported_type(f.type) for f in schema):raise ParseError("Unsupported Parquet type")
        md=pf.metadata
        if md.num_columns!=len(schema) or md.num_rows>MAX_ROWS or md.num_row_groups>MAX_GROUPS:raise ParseError("Parquet metadata limits")
        total=rows=0
        for i in range(md.num_row_groups):
            rg=md.row_group(i);rows+=rg.num_rows
            if rg.num_rows>MAX_GROUP_ROWS or rg.total_byte_size>MAX_GROUP_BYTES:raise ParseError("Parquet row group limit")
            group=0
            for j in range(rg.num_columns):
                c=rg.column(j)
                if c.file_path or c.compression not in ("UNCOMPRESSED","SNAPPY","ZSTD"):raise ParseError("External or unsupported Parquet codec")
                n=c.total_uncompressed_size;compressed=c.total_compressed_size
                if n<0 or compressed<0 or compressed>size:raise ParseError("Invalid Parquet column size")
                group+=n
                offsets=[x for x in (c.data_page_offset,c.dictionary_page_offset) if x is not None]
                if not offsets or min(offsets)<4 or min(offsets)+compressed>size-foot-8:raise ParseError("Invalid Parquet column offset")
            if group>MAX_GROUP_BYTES:raise ParseError("Parquet decompression group limit")
            total+=group
            if total>MAX_DECODED:raise ParseError("Parquet decompression total limit")
        if rows!=md.num_rows:raise ParseError("Parquet row count mismatch")
        actual=decoded=0
        for batch in pf.iter_batches(batch_size=1024,use_threads=False):
            decoded+=batch.nbytes
            if batch.nbytes>MAX_GROUP_BYTES or decoded>MAX_DECODED:raise ParseError("Decoded batch byte limit")
            for row in batch.to_pylist():
                actual+=1
                if actual>md.num_rows:raise ParseError("Unexpected Parquet rows")
                cost=0
                for v in row.values():
                    if isinstance(v,str):text_value(v);cost+=len(v.encode("utf-8"))
                    elif type(v) is float and not math.isfinite(v):raise ParseError("Nonfinite Parquet number")
                    else:cost+=16
                if cost>MAX_RECORD:raise ParseError("Parquet record byte limit")
                yield row
        if actual!=md.num_rows:raise ParseError("Decoded row count mismatch")
    except (pa.ArrowException,OSError,OverflowError) as e:raise ParseError("Invalid Parquet data") from e

class SourceReader:
    def __init__(self,gateway):self.gateway=gateway
    def rows(self,source_id,*,delimiter=",",exact_numbers=False):
        # Format is trusted catalog metadata, never a caller override.
        g=self.gateway
        with g.cat._cur() as c:
            c.execute("SELECT u.format,s.bytes FROM ingestion.sources s JOIN ingestion.upload_sessions u ON u.id=s.upload_id WHERE s.id=%s AND s.owner_subject=%s",(UUID(str(source_id)),g.cat.owner));r=c.fetchone()
        if not r:raise NotFound("Source not found")
        blocks=g.iter_source(source_id)
        try:
            if r["format"]=="csv":yield from csv_rows(blocks,delimiter)
            elif r["format"]=="jsonl":yield from jsonl_rows(blocks,exact_numbers=exact_numbers)
            elif r["format"]=="parquet":
                with disk_spool() as p:
                    n=0
                    with p.open("wb") as f:
                        for b in blocks:
                            n+=len(b)
                            if n>MAX_SOURCE or n>r["bytes"]:raise IntegrityError("Source spool exceeds limit")
                            f.write(b)
                    if n!=r["bytes"]:raise IntegrityError("Source length mismatch")
                    yield from parquet_rows(p)
            else:raise ParseError("Unsupported source format")
        finally:blocks.close()
