CREATE TABLE atlas.snapshot_preparations (
 transaction_id uuid PRIMARY KEY, table_id uuid NOT NULL, snapshot_id uuid NOT NULL UNIQUE,
 parent_id uuid NOT NULL, base_revision bigint NOT NULL CHECK(base_revision>=0),
 revision bigint NOT NULL CHECK(revision=base_revision+1),
 schema_id uuid NOT NULL, path text NOT NULL UNIQUE,
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 bytes bigint NOT NULL CHECK(bytes BETWEEN 1 AND 8388608),
 row_count bigint NOT NULL CHECK(row_count>0), file_count integer NOT NULL CHECK(file_count BETWEEN 1 AND 10000),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(table_id,transaction_id),
 CHECK(path='tables/'||table_id::text||'/snapshots/'||snapshot_id::text||'.json'),
 FOREIGN KEY(table_id,transaction_id) REFERENCES atlas.transactions(table_id,id),
 FOREIGN KEY(table_id,parent_id,base_revision) REFERENCES atlas.snapshots(table_id,id,revision),
 FOREIGN KEY(table_id,schema_id) REFERENCES atlas.schema_versions(table_id,id)
);
CREATE TABLE atlas.prepared_manifests (
 table_id uuid NOT NULL, transaction_id uuid NOT NULL, manifest_id uuid NOT NULL,
 ordinal integer NOT NULL CHECK(ordinal BETWEEN 0 AND 9999),
 PRIMARY KEY(transaction_id,ordinal), UNIQUE(transaction_id,manifest_id),
 FOREIGN KEY(table_id,transaction_id) REFERENCES atlas.snapshot_preparations(table_id,transaction_id),
 FOREIGN KEY(table_id,manifest_id) REFERENCES atlas.manifests(table_id,id)
);
CREATE TRIGGER immutable_preparation BEFORE UPDATE ON atlas.snapshot_preparations FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_prepared_manifest BEFORE UPDATE ON atlas.prepared_manifests FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
