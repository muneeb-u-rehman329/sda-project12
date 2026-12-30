CREATE SCHEMA atlas;
CREATE TABLE atlas.datasets (
 id uuid PRIMARY KEY, name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(owner_subject,name)
);
CREATE TABLE atlas.tables (
 id uuid PRIMARY KEY, dataset_id uuid NOT NULL REFERENCES atlas.datasets(id),
 name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 revision bigint NOT NULL DEFAULT 0 CHECK(revision>=0),
 current_snapshot_id uuid NOT NULL, current_schema_id uuid NOT NULL,
 next_field_id bigint NOT NULL CHECK(next_field_id>0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(dataset_id,name)
);
CREATE TABLE atlas.schema_versions (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 version bigint NOT NULL CHECK(version>=1), created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(table_id,id), UNIQUE(table_id,version)
);
CREATE TABLE atlas.columns (
 table_id uuid NOT NULL, schema_id uuid NOT NULL, field_id bigint NOT NULL CHECK(field_id>0),
 name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 physical_name text GENERATED ALWAYS AS ('f_'||field_id::text) STORED,
 logical_type text NOT NULL CHECK(logical_type IN ('boolean','int64','double','utf8','date','timestamp_utc')),
 nullable boolean NOT NULL, ordinal integer NOT NULL CHECK(ordinal>=0),
 PRIMARY KEY(schema_id,field_id), UNIQUE(schema_id,name), UNIQUE(schema_id,ordinal),
 FOREIGN KEY(table_id,schema_id) REFERENCES atlas.schema_versions(table_id,id)
);
CREATE TABLE atlas.snapshots (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 revision bigint NOT NULL CHECK(revision>=0), parent_id uuid, schema_id uuid NOT NULL,
 operation text NOT NULL CHECK(operation IN ('create','append','update','delete','restore','schema','compact')),
 committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 row_count bigint NOT NULL CHECK(row_count>=0),
 UNIQUE(table_id,id), UNIQUE(table_id,revision), UNIQUE(table_id,id,revision),
 UNIQUE(table_id,id,revision,schema_id),
 FOREIGN KEY(table_id,parent_id) REFERENCES atlas.snapshots(table_id,id),
 FOREIGN KEY(table_id,schema_id) REFERENCES atlas.schema_versions(table_id,id),
 CHECK((revision=0 AND parent_id IS NULL AND operation='create' AND row_count=0) OR
       (revision>0 AND parent_id IS NOT NULL AND parent_id<>id AND operation<>'create'))
);
ALTER TABLE atlas.tables ADD CONSTRAINT current_snapshot_consistency
 FOREIGN KEY(id,current_snapshot_id,revision,current_schema_id)
 REFERENCES atlas.snapshots(table_id,id,revision,schema_id) DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE atlas.manifests (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 path text NOT NULL UNIQUE CHECK(path='tables/'||table_id::text||'/manifests/'||id::text||'.json'),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'), bytes bigint NOT NULL CHECK(bytes>0),
 file_count integer NOT NULL CHECK(file_count BETWEEN 0 AND 1000),
 UNIQUE(table_id,id)
);
CREATE TABLE atlas.data_files (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 path text NOT NULL UNIQUE CHECK(path='tables/'||table_id::text||'/data/'||id::text||'.parquet'),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'), bytes bigint NOT NULL CHECK(bytes>0),
 rows bigint NOT NULL CHECK(rows>=0), schema_id uuid NOT NULL,
 stats jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(stats)='object' AND octet_length(stats::text)<=65536),
 UNIQUE(table_id,id), FOREIGN KEY(table_id,schema_id) REFERENCES atlas.schema_versions(table_id,id)
);
CREATE TABLE atlas.snapshot_manifests (
 table_id uuid NOT NULL, snapshot_id uuid NOT NULL, manifest_id uuid NOT NULL,
 ordinal integer NOT NULL CHECK(ordinal>=0),
 PRIMARY KEY(snapshot_id,ordinal), UNIQUE(snapshot_id,manifest_id),
 FOREIGN KEY(table_id,snapshot_id) REFERENCES atlas.snapshots(table_id,id),
 FOREIGN KEY(table_id,manifest_id) REFERENCES atlas.manifests(table_id,id)
);
CREATE TABLE atlas.manifest_files (
 table_id uuid NOT NULL, manifest_id uuid NOT NULL, file_id uuid NOT NULL,
 ordinal integer NOT NULL CHECK(ordinal>=0 AND ordinal<1000),
 PRIMARY KEY(manifest_id,ordinal), UNIQUE(manifest_id,file_id),
 FOREIGN KEY(table_id,manifest_id) REFERENCES atlas.manifests(table_id,id),
 FOREIGN KEY(table_id,file_id) REFERENCES atlas.data_files(table_id,id)
);
CREATE TABLE atlas.transactions (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 base_revision bigint NOT NULL CHECK(base_revision>=0), base_snapshot_id uuid NOT NULL,
 operation text NOT NULL CHECK(operation IN ('append','update','delete','restore','schema','compact')),
 request_hash text NOT NULL CHECK(request_hash ~ '^[0-9a-f]{64}$'),
 idempotency_key text NOT NULL CHECK(length(idempotency_key) BETWEEN 1 AND 128),
 state text NOT NULL DEFAULT 'OPEN' CHECK(state IN ('OPEN','STAGED','COMMITTED','ABORTED','CONFLICTED','EXPIRED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), expires_at timestamptz NOT NULL,
 CHECK(expires_at>created_at), UNIQUE(table_id,id), UNIQUE(table_id,owner_subject,idempotency_key),
 FOREIGN KEY(table_id,base_snapshot_id,base_revision) REFERENCES atlas.snapshots(table_id,id,revision)
);
CREATE TABLE atlas.commit_records (
 transaction_id uuid PRIMARY KEY, table_id uuid NOT NULL, snapshot_id uuid NOT NULL UNIQUE,
 revision bigint NOT NULL CHECK(revision>0), committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(table_id,revision),
 FOREIGN KEY(table_id,transaction_id) REFERENCES atlas.transactions(table_id,id),
 FOREIGN KEY(table_id,snapshot_id,revision) REFERENCES atlas.snapshots(table_id,id,revision)
);
CREATE TABLE atlas.reader_leases (
 id uuid PRIMARY KEY, table_id uuid NOT NULL, snapshot_id uuid NOT NULL,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), expires_at timestamptz NOT NULL,
 CHECK(expires_at>created_at), FOREIGN KEY(table_id,snapshot_id) REFERENCES atlas.snapshots(table_id,id)
);
CREATE TABLE atlas.maintenance_jobs (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 kind text NOT NULL CHECK(kind IN ('compact','reconcile','gc')),
 state text NOT NULL CHECK(state IN ('PENDING','RUNNING','SUCCESS','FAILED','CANCELLED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 result jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(result)='object')
);
CREATE TABLE atlas.audit_events (
 id uuid PRIMARY KEY, table_id uuid REFERENCES atlas.tables(id),
 actor text NOT NULL CHECK(length(actor) BETWEEN 1 AND 256), action text NOT NULL CHECK(length(action) BETWEEN 1 AND 128),
 occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 detail jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(detail)='object')
);
CREATE INDEX snapshots_time_idx ON atlas.snapshots(table_id,committed_at DESC,revision DESC);
CREATE INDEX tx_expiry_idx ON atlas.transactions(state,expires_at);
CREATE INDEX leases_expiry_idx ON atlas.reader_leases(table_id,expires_at);
CREATE INDEX audit_table_time_idx ON atlas.audit_events(table_id,occurred_at DESC);
CREATE INDEX jobs_state_idx ON atlas.maintenance_jobs(table_id,state);
CREATE INDEX files_schema_idx ON atlas.data_files(table_id,schema_id);
-- Revision 0 is created atomically by the repository. Publishing nonzero revisions belongs to 02E.
CREATE FUNCTION atlas.check_snapshot_parent() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.revision>0 AND NOT EXISTS(SELECT 1 FROM atlas.snapshots p WHERE p.table_id=NEW.table_id AND p.id=NEW.parent_id AND p.revision=NEW.revision-1) THEN
  RAISE EXCEPTION 'snapshot parent must be preceding revision' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER snapshot_parent BEFORE INSERT ON atlas.snapshots FOR EACH ROW EXECUTE FUNCTION atlas.check_snapshot_parent();
CREATE FUNCTION atlas.guard_table_revision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.revision<>OLD.revision+1 OR NEW.current_snapshot_id=OLD.current_snapshot_id OR NEW.next_field_id<OLD.next_field_id THEN
  RAISE EXCEPTION 'invalid table revision advance' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER table_revision_guard BEFORE UPDATE OF revision,current_snapshot_id,current_schema_id,next_field_id ON atlas.tables
 FOR EACH ROW EXECUTE FUNCTION atlas.guard_table_revision();

-- Published metadata is immutable; future maintenance must use explicit new records.
CREATE FUNCTION atlas.reject_metadata_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'immutable metadata record' USING ERRCODE='23514';
END $$;
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.schema_versions FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.columns FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.snapshots FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.manifests FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.data_files FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.snapshot_manifests FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.manifest_files FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.commit_records FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
CREATE TRIGGER immutable_metadata BEFORE UPDATE ON atlas.audit_events FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
