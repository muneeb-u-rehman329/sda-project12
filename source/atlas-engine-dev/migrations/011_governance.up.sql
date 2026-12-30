CREATE TABLE atlas.lineage_edges (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 source_table_id uuid NOT NULL REFERENCES atlas.tables(id),
 source_snapshot_id uuid NOT NULL,
 target_table_id uuid NOT NULL REFERENCES atlas.tables(id),
 target_snapshot_id uuid NOT NULL,
 field_mapping jsonb NOT NULL DEFAULT '[]'::jsonb CHECK(jsonb_typeof(field_mapping)='array' AND octet_length(field_mapping::text)<=65536),
 created_by text NOT NULL CHECK(length(created_by) BETWEEN 1 AND 256),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK(source_table_id<>target_table_id),
 FOREIGN KEY(source_table_id,source_snapshot_id) REFERENCES atlas.snapshots(table_id,id),
 FOREIGN KEY(target_table_id,target_snapshot_id) REFERENCES atlas.snapshots(table_id,id),
 UNIQUE(owner_subject,source_snapshot_id,target_snapshot_id)
);
CREATE FUNCTION atlas.guard_lineage_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM atlas.tables s JOIN atlas.datasets sd ON sd.id=s.dataset_id JOIN atlas.tables t ON t.id=NEW.target_table_id JOIN atlas.datasets td ON td.id=t.dataset_id WHERE s.id=NEW.source_table_id AND sd.owner_subject=NEW.owner_subject AND td.owner_subject=NEW.owner_subject) THEN
  RAISE EXCEPTION 'lineage owner mismatch' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER lineage_owner BEFORE INSERT OR UPDATE ON atlas.lineage_edges FOR EACH ROW EXECUTE FUNCTION atlas.guard_lineage_owner();
CREATE INDEX lineage_target_idx ON atlas.lineage_edges(owner_subject,target_table_id);
CREATE INDEX lineage_source_idx ON atlas.lineage_edges(owner_subject,source_table_id);

CREATE TABLE atlas.quality_rules (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 table_id uuid NOT NULL REFERENCES atlas.tables(id),
 name text NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 field_id bigint,
 kind text NOT NULL CHECK(kind IN ('not_null','unique','min_value','max_value','row_count_change_pct')),
 threshold numeric(24,9) NOT NULL DEFAULT 0,
 enabled boolean NOT NULL DEFAULT true,
 version integer NOT NULL DEFAULT 1 CHECK(version>0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,table_id,name,version)
);
CREATE FUNCTION atlas.guard_quality_rule_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=NEW.table_id AND d.owner_subject=NEW.owner_subject) THEN
  RAISE EXCEPTION 'quality rule owner mismatch' USING ERRCODE='23514';
 END IF;
 IF NEW.kind<>'row_count_change_pct' AND NOT EXISTS(SELECT 1 FROM atlas.columns c WHERE c.table_id=NEW.table_id AND c.field_id=NEW.field_id AND ((NEW.kind IN ('min_value','max_value') AND c.logical_type IN ('int64','double')) OR NEW.kind IN ('not_null','unique'))) THEN
  RAISE EXCEPTION 'quality rule field unavailable or incompatible' USING ERRCODE='23514';
 END IF;
 IF NEW.kind='row_count_change_pct' AND NEW.field_id IS NOT NULL THEN RAISE EXCEPTION 'row count rule cannot name a field' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER quality_rule_owner BEFORE INSERT OR UPDATE ON atlas.quality_rules FOR EACH ROW EXECUTE FUNCTION atlas.guard_quality_rule_owner();
CREATE INDEX quality_rules_table_idx ON atlas.quality_rules(owner_subject,table_id,enabled);

CREATE TABLE atlas.quality_runs (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 table_id uuid NOT NULL,
 snapshot_id uuid NOT NULL,
 outcome text NOT NULL CHECK(outcome IN ('PASSED','FAILED')),
 results jsonb NOT NULL CHECK(jsonb_typeof(results)='array' AND octet_length(results::text)<=1048576),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY(table_id,snapshot_id) REFERENCES atlas.snapshots(table_id,id),
 UNIQUE(owner_subject,table_id,snapshot_id,id)
);
CREATE TABLE atlas.quality_alerts (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL,
 run_id uuid NOT NULL REFERENCES atlas.quality_runs(id),
 rule_id uuid NOT NULL REFERENCES atlas.quality_rules(id),
 detail jsonb NOT NULL CHECK(jsonb_typeof(detail)='object'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(run_id,rule_id)
);

CREATE TABLE atlas.column_policies (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 table_id uuid NOT NULL REFERENCES atlas.tables(id),
 field_id bigint NOT NULL CHECK(field_id>0),
 principal text NOT NULL CHECK(length(principal) BETWEEN 1 AND 256),
 action text NOT NULL CHECK(action IN ('deny','null','redact')),
 enabled boolean NOT NULL DEFAULT true,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,table_id,field_id,principal)
);
CREATE FUNCTION atlas.guard_column_policy_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=NEW.table_id AND d.owner_subject=NEW.owner_subject) THEN
  RAISE EXCEPTION 'column policy owner mismatch' USING ERRCODE='23514';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM atlas.columns c WHERE c.table_id=NEW.table_id AND c.field_id=NEW.field_id) THEN
  RAISE EXCEPTION 'column policy field unavailable' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER column_policy_owner BEFORE INSERT OR UPDATE ON atlas.column_policies FOR EACH ROW EXECUTE FUNCTION atlas.guard_column_policy_owner();
CREATE INDEX column_policy_lookup ON atlas.column_policies(owner_subject,table_id,principal,enabled);

CREATE TABLE atlas.erasure_requests (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 requested_by text NOT NULL CHECK(length(requested_by) BETWEEN 1 AND 256),
 root_table_id uuid NOT NULL REFERENCES atlas.tables(id),
 field_id bigint NOT NULL CHECK(field_id>0),
 subject_fingerprint text NOT NULL CHECK(subject_fingerprint ~ '^[0-9a-f]{64}$'),
 affected_table_ids uuid[] NOT NULL CHECK(cardinality(affected_table_ids) BETWEEN 1 AND 1000),
 state text NOT NULL DEFAULT 'PENDING' CHECK(state IN ('PENDING','BLOCKED','VERIFIED')),
 verification jsonb NOT NULL DEFAULT '{}'::jsonb CHECK(jsonb_typeof(verification)='object'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 completed_at timestamptz
);
CREATE FUNCTION atlas.guard_erasure_owner() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=NEW.root_table_id AND d.owner_subject=NEW.owner_subject) THEN
  RAISE EXCEPTION 'erasure owner mismatch' USING ERRCODE='23514';
 END IF;
 IF NEW.state='VERIFIED' AND (NEW.completed_at IS NULL OR NEW.verification='{}'::jsonb) THEN
  RAISE EXCEPTION 'verified erasure requires evidence' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER erasure_owner BEFORE INSERT OR UPDATE ON atlas.erasure_requests FOR EACH ROW EXECUTE FUNCTION atlas.guard_erasure_owner();
CREATE INDEX erasure_pending_idx ON atlas.erasure_requests(owner_subject,created_at) WHERE state<>'VERIFIED';

CREATE TABLE atlas.query_usage (
 id uuid PRIMARY KEY,
 owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 team text NOT NULL CHECK(length(team) BETWEEN 1 AND 128),
 principal text NOT NULL CHECK(length(principal) BETWEEN 1 AND 256),
 table_id uuid NOT NULL REFERENCES atlas.tables(id),
 snapshot_id uuid NOT NULL,
 verified_bytes bigint NOT NULL CHECK(verified_bytes>=0),
 verified_files integer NOT NULL CHECK(verified_files>=0),
 elapsed_ms double precision NOT NULL CHECK(elapsed_ms>=0),
 result_rows integer NOT NULL CHECK(result_rows>=0),
 estimated_cost numeric(18,9) NOT NULL CHECK(estimated_cost>=0),
 occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY(table_id,snapshot_id) REFERENCES atlas.snapshots(table_id,id)
);
CREATE INDEX query_usage_team_time ON atlas.query_usage(owner_subject,team,occurred_at DESC);
CREATE INDEX query_usage_table_time ON atlas.query_usage(owner_subject,table_id,occurred_at DESC);

CREATE TABLE atlas.erasure_table_blocks (
 request_id uuid NOT NULL REFERENCES atlas.erasure_requests(id),
 owner_subject text NOT NULL,
 table_id uuid NOT NULL REFERENCES atlas.tables(id),
 PRIMARY KEY(request_id,table_id)
);
CREATE INDEX erasure_block_lookup ON atlas.erasure_table_blocks(owner_subject,table_id);
