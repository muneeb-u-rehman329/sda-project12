CREATE SCHEMA ingestion;
CREATE TABLE ingestion.upload_sessions (
 id uuid PRIMARY KEY, owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 idempotency_key text NOT NULL CHECK(length(idempotency_key) BETWEEN 1 AND 128),
 request_hash text NOT NULL CHECK(request_hash ~ '^[0-9a-f]{64}$'),
 filename text NOT NULL CHECK(length(filename) BETWEEN 1 AND 255),
 format text NOT NULL CHECK(format IN ('csv','jsonl','parquet')),
 expected_bytes bigint NOT NULL CHECK(expected_bytes BETWEEN 1 AND 268435456),
 expected_sha256 text NOT NULL CHECK(expected_sha256 ~ '^[0-9a-f]{64}$'),
 state text NOT NULL DEFAULT 'UPLOADING' CHECK(state IN ('UPLOADING','FINALIZED','ABORTED','EXPIRED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(), expires_at timestamptz NOT NULL,
 CHECK(expires_at>created_at AND expires_at<=created_at+interval '24 hours'),
 UNIQUE(owner_subject,id), UNIQUE(owner_subject,idempotency_key)
);
CREATE TABLE ingestion.upload_chunks (
 owner_subject text NOT NULL, upload_id uuid NOT NULL, ordinal integer NOT NULL CHECK(ordinal BETWEEN 0 AND 31),
 bytes integer NOT NULL CHECK(bytes BETWEEN 1 AND 8388608), sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 path text NOT NULL UNIQUE CHECK(path='uploads/'||upload_id::text||'/chunks/'||ordinal::text),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(upload_id,ordinal), FOREIGN KEY(owner_subject,upload_id) REFERENCES ingestion.upload_sessions(owner_subject,id)
);
CREATE TABLE ingestion.sources (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, upload_id uuid NOT NULL UNIQUE,
 bytes bigint NOT NULL CHECK(bytes BETWEEN 1 AND 268435456), sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,id), FOREIGN KEY(owner_subject,upload_id) REFERENCES ingestion.upload_sessions(owner_subject,id)
);
CREATE TABLE ingestion.validation_policies (
 id uuid PRIMARY KEY, owner_subject text NOT NULL CHECK(length(owner_subject) BETWEEN 1 AND 256),
 mode text NOT NULL CHECK(mode IN ('strict','quarantine','threshold')),
 max_error_bps integer NOT NULL CHECK(max_error_bps BETWEEN 0 AND 10000),
 max_rejected_rows bigint NOT NULL CHECK(max_rejected_rows BETWEEN 0 AND 1000000),
 CHECK(mode<>'strict' OR (max_error_bps=0 AND max_rejected_rows=0)),
 UNIQUE(owner_subject,id)
);
CREATE TABLE ingestion.schema_proposals (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, source_id uuid NOT NULL,
 fields jsonb NOT NULL CHECK(jsonb_typeof(fields)='array' AND jsonb_array_length(fields) BETWEEN 1 AND 32 AND octet_length(fields::text)<=65536),
 sampled_rows integer NOT NULL CHECK(sampled_rows BETWEEN 0 AND 10000),
 sampled_bytes integer NOT NULL CHECK(sampled_bytes BETWEEN 0 AND 4194304),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,id,source_id), FOREIGN KEY(owner_subject,source_id) REFERENCES ingestion.sources(owner_subject,id)
);
CREATE TABLE ingestion.jobs (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, table_id uuid NOT NULL,
 source_id uuid NOT NULL, policy_id uuid NOT NULL, proposal_id uuid NOT NULL,
 base_revision bigint NOT NULL CHECK(base_revision>=0), base_snapshot_id uuid NOT NULL, schema_id uuid NOT NULL,
 idempotency_key text NOT NULL CHECK(length(idempotency_key) BETWEEN 1 AND 128),
 request_hash text NOT NULL CHECK(request_hash ~ '^[0-9a-f]{64}$'),
 state text NOT NULL DEFAULT 'QUEUED' CHECK(state IN ('QUEUED','RUNNING','STAGED','COMMITTING','SUCCEEDED','FAILED','CANCELLED','CONFLICTED')),
 cancel_requested boolean NOT NULL DEFAULT false,
 quarantine_budget bigint NOT NULL DEFAULT 67108864 CHECK(quarantine_budget BETWEEN 0 AND 67108864),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,id), UNIQUE(owner_subject,table_id,idempotency_key), UNIQUE(owner_subject,id,table_id,schema_id),
 FOREIGN KEY(owner_subject,source_id) REFERENCES ingestion.sources(owner_subject,id),
 FOREIGN KEY(owner_subject,policy_id) REFERENCES ingestion.validation_policies(owner_subject,id),
 FOREIGN KEY(owner_subject,proposal_id,source_id) REFERENCES ingestion.schema_proposals(owner_subject,id,source_id),
 FOREIGN KEY(table_id,base_snapshot_id,base_revision,schema_id) REFERENCES atlas.snapshots(table_id,id,revision,schema_id)
);
CREATE TABLE ingestion.column_mappings (
 owner_subject text NOT NULL, job_id uuid NOT NULL, table_id uuid NOT NULL, schema_id uuid NOT NULL,
 source_name text NOT NULL CHECK(length(source_name) BETWEEN 1 AND 128), field_id bigint NOT NULL,
 PRIMARY KEY(job_id,field_id), UNIQUE(job_id,source_name),
 FOREIGN KEY(owner_subject,job_id,table_id,schema_id) REFERENCES ingestion.jobs(owner_subject,id,table_id,schema_id),
 FOREIGN KEY(schema_id,field_id) REFERENCES atlas.columns(schema_id,field_id)
);
CREATE TABLE ingestion.attempts (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, job_id uuid NOT NULL, ordinal integer NOT NULL CHECK(ordinal BETWEEN 1 AND 4),
 transaction_id uuid UNIQUE, state text NOT NULL DEFAULT 'RUNNING' CHECK(state IN ('RUNNING','STAGED','COMMITTING','SUCCEEDED','FAILED','CANCELLED','CONFLICTED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(owner_subject,job_id,id), UNIQUE(job_id,ordinal),
 FOREIGN KEY(owner_subject,job_id) REFERENCES ingestion.jobs(owner_subject,id),
 FOREIGN KEY(transaction_id) REFERENCES atlas.transactions(id)
);
CREATE UNIQUE INDEX one_active_attempt ON ingestion.attempts(job_id) WHERE state IN ('RUNNING','STAGED','COMMITTING');
CREATE TABLE ingestion.worker_leases (
 owner_subject text NOT NULL, job_id uuid PRIMARY KEY, attempt_id uuid NOT NULL,
 worker_id text NOT NULL CHECK(length(worker_id) BETWEEN 1 AND 128), generation bigint NOT NULL CHECK(generation>0),
 fence uuid NOT NULL UNIQUE, heartbeat_at timestamptz NOT NULL, expires_at timestamptz NOT NULL,
 CHECK(expires_at>heartbeat_at AND expires_at<=heartbeat_at+interval '45 seconds'),
 FOREIGN KEY(owner_subject,job_id,attempt_id) REFERENCES ingestion.attempts(owner_subject,job_id,id)
);
CREATE TABLE ingestion.quarantine_files (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, job_id uuid NOT NULL, attempt_id uuid NOT NULL,
 ordinal integer NOT NULL CHECK(ordinal BETWEEN 0 AND 1023),
 path text NOT NULL UNIQUE CHECK(path='jobs/'||job_id::text||'/attempts/'||attempt_id::text||'/'||id::text||'.jsonl'),
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'), bytes bigint NOT NULL CHECK(bytes BETWEEN 1 AND 8388608),
 rejected_rows bigint NOT NULL CHECK(rejected_rows BETWEEN 1 AND 1000000),
 UNIQUE(attempt_id,ordinal), FOREIGN KEY(owner_subject,job_id,attempt_id) REFERENCES ingestion.attempts(owner_subject,job_id,id)
);
CREATE TABLE ingestion.progress (
 owner_subject text NOT NULL, job_id uuid NOT NULL, attempt_id uuid PRIMARY KEY,
 bytes_read bigint NOT NULL DEFAULT 0 CHECK(bytes_read BETWEEN 0 AND 268435456),
 processed_rows bigint NOT NULL DEFAULT 0 CHECK(processed_rows BETWEEN 0 AND 10000000),
 valid_rows bigint NOT NULL DEFAULT 0 CHECK(valid_rows>=0), rejected_rows bigint NOT NULL DEFAULT 0 CHECK(rejected_rows>=0),
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK(processed_rows=valid_rows+rejected_rows),
 FOREIGN KEY(owner_subject,job_id,attempt_id) REFERENCES ingestion.attempts(owner_subject,job_id,id)
);
CREATE TABLE ingestion.receipts (
 owner_subject text NOT NULL, job_id uuid PRIMARY KEY, attempt_id uuid NOT NULL,
 transaction_id uuid NOT NULL UNIQUE REFERENCES atlas.commit_records(transaction_id),
 accepted_rows bigint NOT NULL CHECK(accepted_rows>0), rejected_rows bigint NOT NULL CHECK(rejected_rows>=0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 FOREIGN KEY(owner_subject,job_id,attempt_id) REFERENCES ingestion.attempts(owner_subject,job_id,id)
);
CREATE UNIQUE INDEX one_active_table_job ON ingestion.jobs(table_id) WHERE state IN ('RUNNING','STAGED','COMMITTING');
CREATE INDEX jobs_queue ON ingestion.jobs(state,created_at,id);
CREATE INDEX jobs_owner ON ingestion.jobs(owner_subject,created_at DESC,id);
CREATE INDEX upload_owner ON ingestion.upload_sessions(owner_subject,created_at DESC,id);
-- Conservative reservations: no reclaim until verified cleanup in later phase.
CREATE FUNCTION ingestion.reserve_upload() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NEW.state<>'UPLOADING' THEN RAISE EXCEPTION 'invalid initial upload state' USING ERRCODE='23514'; END IF;
 PERFORM pg_advisory_xact_lock(470301);
 IF (SELECT coalesce(sum(expected_bytes),0) FROM ingestion.upload_sessions)+NEW.expected_bytes>1073741824
 OR (SELECT coalesce(sum(expected_bytes),0) FROM ingestion.upload_sessions WHERE owner_subject=NEW.owner_subject)+NEW.expected_bytes>536870912
 OR (SELECT count(*) FROM ingestion.upload_sessions WHERE owner_subject=NEW.owner_subject)>=128 THEN
 RAISE EXCEPTION 'source reservation quota' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER reserve_upload BEFORE INSERT ON ingestion.upload_sessions FOR EACH ROW EXECUTE FUNCTION ingestion.reserve_upload();
CREATE FUNCTION ingestion.check_chunk() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE u ingestion.upload_sessions%ROWTYPE;
BEGIN
 SELECT * INTO STRICT u FROM ingestion.upload_sessions WHERE id=NEW.upload_id AND owner_subject=NEW.owner_subject FOR UPDATE;
 IF u.state<>'UPLOADING' OR u.expires_at<=clock_timestamp() OR NEW.ordinal*8388608>=u.expected_bytes
 OR NEW.bytes<>least(8388608,u.expected_bytes-NEW.ordinal*8388608) THEN
 RAISE EXCEPTION 'invalid chunk reservation' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_chunk BEFORE INSERT ON ingestion.upload_chunks FOR EACH ROW EXECUTE FUNCTION ingestion.check_chunk();
CREATE FUNCTION ingestion.check_source() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE u ingestion.upload_sessions%ROWTYPE;
BEGIN
 SELECT * INTO STRICT u FROM ingestion.upload_sessions WHERE id=NEW.upload_id AND owner_subject=NEW.owner_subject FOR UPDATE;
 IF u.state<>'FINALIZED' OR NEW.bytes<>u.expected_bytes OR NEW.sha256<>u.expected_sha256 THEN
 RAISE EXCEPTION 'source metadata mismatch' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_source BEFORE INSERT ON ingestion.sources FOR EACH ROW EXECUTE FUNCTION ingestion.check_source();
CREATE FUNCTION ingestion.guard_upload() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (to_jsonb(NEW)-'state')<>(to_jsonb(OLD)-'state') OR OLD.state<>'UPLOADING' OR NEW.state NOT IN ('FINALIZED','ABORTED','EXPIRED') THEN
 RAISE EXCEPTION 'invalid upload transition' USING ERRCODE='23514'; END IF;
 IF NEW.state='FINALIZED' AND (OLD.expires_at<=clock_timestamp() OR
 (SELECT coalesce(sum(bytes),0) FROM ingestion.upload_chunks WHERE upload_id=OLD.id)<>OLD.expected_bytes) THEN
 RAISE EXCEPTION 'incomplete or expired upload' USING ERRCODE='23514'; END IF;
 IF NEW.state='EXPIRED' AND OLD.expires_at>clock_timestamp() THEN RAISE EXCEPTION 'not expired' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_upload BEFORE UPDATE ON ingestion.upload_sessions FOR EACH ROW EXECUTE FUNCTION ingestion.guard_upload();
CREATE FUNCTION ingestion.check_job() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 PERFORM pg_advisory_xact_lock(470302);
 IF NEW.state<>'QUEUED' OR NEW.cancel_requested OR NOT EXISTS(SELECT 1 FROM atlas.tables t JOIN atlas.datasets d ON d.id=t.dataset_id WHERE t.id=NEW.table_id AND d.owner_subject=NEW.owner_subject AND t.revision=NEW.base_revision AND t.current_schema_id=NEW.schema_id) THEN
 RAISE EXCEPTION 'invalid job owner or revision' USING ERRCODE='23514'; END IF;
 IF (SELECT coalesce(sum(quarantine_budget),0) FROM ingestion.jobs)+NEW.quarantine_budget>536870912
 OR (SELECT coalesce(sum(quarantine_budget),0) FROM ingestion.jobs WHERE owner_subject=NEW.owner_subject)+NEW.quarantine_budget>268435456
 OR (SELECT count(*) FROM ingestion.jobs WHERE owner_subject=NEW.owner_subject)>=128 THEN
 RAISE EXCEPTION 'job reservation quota' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_job BEFORE INSERT ON ingestion.jobs FOR EACH ROW EXECUTE FUNCTION ingestion.check_job();
CREATE FUNCTION ingestion.guard_job() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF (to_jsonb(NEW)-'state'-'cancel_requested')<>(to_jsonb(OLD)-'state'-'cancel_requested') OR (OLD.cancel_requested AND NOT NEW.cancel_requested) OR OLD.state IN ('SUCCEEDED','FAILED','CANCELLED','CONFLICTED') THEN RAISE EXCEPTION 'immutable job configuration or terminal state' USING ERRCODE='23514'; END IF;
 IF NEW.state<>OLD.state AND NOT ((OLD.state='QUEUED' AND NEW.state IN ('RUNNING','CANCELLED','FAILED','CONFLICTED')) OR
 (OLD.state='RUNNING' AND NEW.state IN ('STAGED','FAILED','CANCELLED','CONFLICTED','QUEUED')) OR
 (OLD.state='STAGED' AND NEW.state IN ('COMMITTING','FAILED','CANCELLED','CONFLICTED','QUEUED')) OR
 (OLD.state='COMMITTING' AND NEW.state IN ('SUCCEEDED','FAILED','CONFLICTED','CANCELLED'))) THEN RAISE EXCEPTION 'invalid job transition' USING ERRCODE='23514'; END IF;
 IF NEW.state='COMMITTING' AND NEW.cancel_requested THEN RAISE EXCEPTION 'cancelled job cannot enter commit' USING ERRCODE='23514'; END IF;
 IF NEW.state='SUCCEEDED' AND NOT EXISTS(SELECT 1 FROM ingestion.receipts WHERE job_id=NEW.id) THEN RAISE EXCEPTION 'receipt required' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_job BEFORE UPDATE ON ingestion.jobs FOR EACH ROW EXECUTE FUNCTION ingestion.guard_job();
CREATE FUNCTION ingestion.check_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' THEN
 IF (to_jsonb(NEW)-'state'-'transaction_id')<>(to_jsonb(OLD)-'state'-'transaction_id') OR (OLD.transaction_id IS NOT NULL AND NEW.transaction_id IS DISTINCT FROM OLD.transaction_id) OR OLD.state IN ('SUCCEEDED','FAILED','CANCELLED','CONFLICTED') OR
 (NEW.state<>OLD.state AND NOT ((OLD.state='RUNNING' AND NEW.state IN ('STAGED','FAILED','CANCELLED','CONFLICTED')) OR (OLD.state='STAGED' AND NEW.state IN ('COMMITTING','FAILED','CANCELLED','CONFLICTED')) OR (OLD.state='COMMITTING' AND NEW.state IN ('SUCCEEDED','FAILED','CANCELLED','CONFLICTED')))) THEN RAISE EXCEPTION 'invalid attempt transition' USING ERRCODE='23514'; END IF;
 ELSE
 IF NEW.state<>'RUNNING' OR NOT EXISTS(SELECT 1 FROM ingestion.jobs WHERE id=NEW.job_id AND owner_subject=NEW.owner_subject AND state='RUNNING' AND NOT cancel_requested) THEN RAISE EXCEPTION 'invalid initial attempt' USING ERRCODE='23514'; END IF;
 END IF;
 IF NEW.state='SUCCEEDED' AND NOT EXISTS(SELECT 1 FROM ingestion.receipts WHERE attempt_id=NEW.id) THEN RAISE EXCEPTION 'attempt receipt required' USING ERRCODE='23514'; END IF;
 IF NEW.transaction_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM atlas.transactions t JOIN ingestion.jobs j ON j.id=NEW.job_id WHERE t.id=NEW.transaction_id AND t.owner_subject=NEW.owner_subject AND t.table_id=j.table_id AND t.base_snapshot_id=j.base_snapshot_id AND t.operation='append') THEN RAISE EXCEPTION 'transaction scope mismatch' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_attempt BEFORE INSERT OR UPDATE ON ingestion.attempts FOR EACH ROW EXECUTE FUNCTION ingestion.check_attempt();
CREATE FUNCTION ingestion.check_progress() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' THEN
 IF (NEW.owner_subject,NEW.job_id,NEW.attempt_id)<>(OLD.owner_subject,OLD.job_id,OLD.attempt_id) OR NEW.bytes_read<OLD.bytes_read OR NEW.valid_rows<OLD.valid_rows OR NEW.rejected_rows<OLD.rejected_rows THEN RAISE EXCEPTION 'progress cannot regress' USING ERRCODE='23514'; END IF;
 END IF;
 IF NEW.bytes_read>(SELECT s.bytes FROM ingestion.jobs j JOIN ingestion.sources s ON s.id=j.source_id WHERE j.id=NEW.job_id) THEN RAISE EXCEPTION 'progress exceeds source' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_progress BEFORE INSERT OR UPDATE ON ingestion.progress FOR EACH ROW EXECUTE FUNCTION ingestion.check_progress();
CREATE FUNCTION ingestion.check_quarantine() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE budget bigint;
BEGIN
 SELECT quarantine_budget INTO STRICT budget FROM ingestion.jobs WHERE id=NEW.job_id AND owner_subject=NEW.owner_subject FOR UPDATE;
 IF (SELECT coalesce(sum(bytes),0) FROM ingestion.quarantine_files WHERE job_id=NEW.job_id)+NEW.bytes>budget THEN RAISE EXCEPTION 'quarantine reservation exceeded' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_quarantine BEFORE INSERT ON ingestion.quarantine_files FOR EACH ROW EXECUTE FUNCTION ingestion.check_quarantine();
CREATE FUNCTION ingestion.check_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM ingestion.attempts a JOIN ingestion.jobs j ON j.id=a.job_id JOIN atlas.commit_records r ON r.transaction_id=a.transaction_id JOIN atlas.transactions t ON t.id=r.transaction_id JOIN atlas.snapshots s ON s.id=r.snapshot_id JOIN atlas.snapshots base ON base.id=j.base_snapshot_id JOIN ingestion.progress p ON p.attempt_id=a.id WHERE a.id=NEW.attempt_id AND a.job_id=NEW.job_id AND a.owner_subject=NEW.owner_subject AND a.transaction_id=NEW.transaction_id AND t.state='COMMITTED' AND a.state='COMMITTING' AND j.state='COMMITTING' AND NOT j.cancel_requested AND s.parent_id=base.id AND s.row_count-base.row_count=NEW.accepted_rows AND p.valid_rows=NEW.accepted_rows AND p.rejected_rows=NEW.rejected_rows) THEN RAISE EXCEPTION 'receipt does not match committed attempt' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_receipt BEFORE INSERT ON ingestion.receipts FOR EACH ROW EXECUTE FUNCTION ingestion.check_receipt();
DO $$ DECLARE n text; BEGIN
 FOREACH n IN ARRAY ARRAY['upload_chunks','sources','validation_policies','schema_proposals','column_mappings','quarantine_files','receipts'] LOOP
 EXECUTE format('CREATE TRIGGER immutable_record BEFORE UPDATE ON ingestion.%I FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update()',n);
 END LOOP;
END $$;

CREATE FUNCTION ingestion.guard_lease() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM ingestion.attempts a JOIN ingestion.jobs j ON j.id=a.job_id WHERE a.id=NEW.attempt_id AND a.job_id=NEW.job_id AND a.owner_subject=NEW.owner_subject AND a.state IN ('RUNNING','STAGED','COMMITTING') AND j.state IN ('RUNNING','STAGED','COMMITTING')) THEN RAISE EXCEPTION 'inactive lease target' USING ERRCODE='23514'; END IF;
 IF TG_OP='INSERT' THEN
 IF NEW.generation<>1 THEN RAISE EXCEPTION 'initial generation must be one' USING ERRCODE='23514'; END IF;
 ELSE
 IF (NEW.owner_subject,NEW.job_id)<>(OLD.owner_subject,OLD.job_id) OR NEW.heartbeat_at<OLD.heartbeat_at THEN RAISE EXCEPTION 'invalid lease identity' USING ERRCODE='23514'; END IF;
 IF NEW.generation=OLD.generation THEN
 IF (NEW.attempt_id,NEW.worker_id,NEW.fence)<>(OLD.attempt_id,OLD.worker_id,OLD.fence) OR OLD.expires_at<=clock_timestamp() OR NEW.expires_at<OLD.expires_at THEN RAISE EXCEPTION 'invalid renewal' USING ERRCODE='23514'; END IF;
 ELSIF NEW.generation<>OLD.generation+1 OR OLD.expires_at>clock_timestamp() OR NEW.fence=OLD.fence THEN RAISE EXCEPTION 'invalid lease takeover' USING ERRCODE='23514'; END IF;
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER guard_lease BEFORE INSERT OR UPDATE ON ingestion.worker_leases FOR EACH ROW EXECUTE FUNCTION ingestion.guard_lease();
