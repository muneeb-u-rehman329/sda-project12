ALTER TABLE ingestion.schema_proposals ADD COLUMN request_key text CHECK(length(request_key) BETWEEN 1 AND 128);
ALTER TABLE ingestion.schema_proposals ADD COLUMN options jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(options)='object' AND octet_length(options::text)<=4096);
ALTER TABLE ingestion.schema_proposals ADD UNIQUE(owner_subject,request_key);
CREATE TABLE ingestion.schema_approvals (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, proposal_id uuid NOT NULL, source_id uuid NOT NULL,
 table_id uuid NOT NULL, schema_id uuid NOT NULL, base_snapshot_id uuid NOT NULL, base_revision bigint NOT NULL CHECK(base_revision>=0),
 request_key text NOT NULL CHECK(length(request_key) BETWEEN 1 AND 128), request_hash text NOT NULL CHECK(request_hash ~ '^[0-9a-f]{64}$'),
 mapping jsonb NOT NULL CHECK(jsonb_typeof(mapping)='array' AND jsonb_array_length(mapping) BETWEEN 1 AND 32 AND octet_length(mapping::text)<=65536),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,request_key),
 FOREIGN KEY(owner_subject,proposal_id,source_id) REFERENCES ingestion.schema_proposals(owner_subject,id,source_id),
 FOREIGN KEY(table_id,base_snapshot_id,base_revision,schema_id) REFERENCES atlas.snapshots(table_id,id,revision,schema_id)
);
CREATE FUNCTION ingestion.check_approval() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE n int;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=NEW.table_id AND d.owner_subject=NEW.owner_subject AND t.current_snapshot_id=NEW.base_snapshot_id AND t.current_schema_id=NEW.schema_id AND t.revision=NEW.base_revision FOR UPDATE OF t) THEN RAISE EXCEPTION 'stale or inaccessible approval target' USING ERRCODE='23514'; END IF;
 SELECT count(*) INTO n FROM jsonb_array_elements(NEW.mapping) m JOIN atlas.columns c ON c.schema_id=NEW.schema_id AND c.field_id=(m->>'field_id')::bigint JOIN ingestion.schema_proposals p ON p.id=NEW.proposal_id WHERE c.logical_type=m->>'type' AND EXISTS(SELECT 1 FROM jsonb_array_elements(p.fields) f WHERE f->>'name'=m->>'source');
 IF n<>jsonb_array_length(NEW.mapping) OR n<>(SELECT count(DISTINCT m->>'source') FROM jsonb_array_elements(NEW.mapping) m) OR n<>(SELECT count(DISTINCT m->>'field_id') FROM jsonb_array_elements(NEW.mapping) m) THEN RAISE EXCEPTION 'invalid approval mapping' USING ERRCODE='23514'; END IF;
 IF EXISTS(SELECT 1 FROM atlas.columns c WHERE c.schema_id=NEW.schema_id AND NOT c.nullable AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(NEW.mapping) m WHERE (m->>'field_id')::bigint=c.field_id)) THEN RAISE EXCEPTION 'required target unmapped' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_approval BEFORE INSERT ON ingestion.schema_approvals FOR EACH ROW EXECUTE FUNCTION ingestion.check_approval();
CREATE TRIGGER immutable_record BEFORE UPDATE ON ingestion.schema_approvals FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
