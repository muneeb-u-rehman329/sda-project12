"""ATF-1 typed metadata records. Persistence constraints are in migrations."""
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID
from enum import Enum

class LogicalType(str,Enum):
    BOOLEAN="boolean"; INT64="int64"; DOUBLE="double"; UTF8="utf8"; DATE="date"; TIMESTAMP_UTC="timestamp_utc"
class TransactionState(str,Enum):
    OPEN="OPEN"; STAGED="STAGED"; COMMITTED="COMMITTED"; ABORTED="ABORTED"; CONFLICTED="CONFLICTED"; EXPIRED="EXPIRED"
@dataclass(frozen=True)
class Dataset:
    id:UUID; name:str; owner_subject:str; created_at:datetime
@dataclass(frozen=True)
class Table:
    id:UUID; dataset_id:UUID; name:str; revision:int; current_snapshot_id:UUID; current_schema_id:UUID; next_field_id:int
@dataclass(frozen=True)
class Column:
    table_id:UUID; schema_id:UUID; field_id:int; name:str; logical_type:str; nullable:bool; ordinal:int
    @property
    def physical_name(self): return f"f_{self.field_id}"
@dataclass(frozen=True)
class SchemaVersion:
    id:UUID; table_id:UUID; version:int
@dataclass(frozen=True)
class Snapshot:
    id:UUID; table_id:UUID; revision:int; parent_id:UUID|None; schema_id:UUID; operation:str; committed_at:datetime; row_count:int
@dataclass(frozen=True)
class Manifest:
    id:UUID; table_id:UUID; path:str; sha256:str; bytes:int; file_count:int
@dataclass(frozen=True)
class DataFile:
    id:UUID; table_id:UUID; path:str; sha256:str; bytes:int; rows:int; schema_id:UUID; stats:dict
@dataclass(frozen=True)
class Transaction:
    id:UUID; table_id:UUID; owner_subject:str; base_revision:int; base_snapshot_id:UUID; operation:str; request_hash:str; idempotency_key:str; state:str; expires_at:datetime
@dataclass(frozen=True)
class CommitRecord:
    transaction_id:UUID; table_id:UUID; snapshot_id:UUID; revision:int; committed_at:datetime
@dataclass(frozen=True)
class ReaderLease:
    id:UUID; table_id:UUID; snapshot_id:UUID; owner_subject:str; expires_at:datetime
@dataclass(frozen=True)
class MaintenanceJob:
    id:UUID; table_id:UUID; kind:str; state:str; result:dict
@dataclass(frozen=True)
class AuditEvent:
    id:UUID; table_id:UUID|None; actor:str; action:str; occurred_at:datetime; detail:dict
@dataclass(frozen=True)
class FieldSpec:
    name:str; logical_type:LogicalType; nullable:bool=True
    def __post_init__(self):
        if not isinstance(self.name,str) or not 1<=len(self.name.strip())<=128 or self.name!=self.name.strip() or "\x00" in self.name:
            raise ValueError("Invalid field name")
        if not isinstance(self.logical_type,LogicalType) or type(self.nullable) is not bool:
            raise ValueError("Invalid field definition")
