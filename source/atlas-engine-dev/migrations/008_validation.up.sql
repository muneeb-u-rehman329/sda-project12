CREATE TABLE ingestion.validation_results (
 attempt_id uuid PRIMARY KEY, owner_subject text NOT NULL, job_id uuid NOT NULL,
 approval_id uuid NOT NULL REFERENCES ingestion.schema_approvals(id),
 outcome text NOT NULL CHECK(outcome IN ('ACCEPTED','REJECTED','FAILED')),
 complete boolean NOT NULL, processed_rows bigint NOT NULL CHECK(processed_rows BETWEEN 0 AND 10000000),
 valid_rows bigint NOT NULL CHECK(valid_rows>=0), rejected_rows bigint NOT NULL CHECK(rejected_rows>=0),
 quarantined_rows bigint NOT NULL CHECK(quarantined_rows>=0 AND quarantined_rows<=rejected_rows),
 error_code text NOT NULL CHECK(error_code IN ('NONE','STRICT','THRESHOLD','REJECT_LIMIT','NO_VALID_ROWS','STRUCTURE','INTEGRITY','QUOTA')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 CHECK(processed_rows=valid_rows+rejected_rows),
 CHECK(outcome<>'ACCEPTED' OR (complete AND valid_rows>0 AND error_code='NONE' AND quarantined_rows=rejected_rows)),
 FOREIGN KEY(owner_subject,job_id,attempt_id) REFERENCES ingestion.attempts(owner_subject,job_id,id)
);
CREATE FUNCTION ingestion.check_validation_result() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS(SELECT 1 FROM ingestion.jobs j JOIN ingestion.schema_approvals a ON a.id=NEW.approval_id JOIN ingestion.progress p ON p.attempt_id=NEW.attempt_id WHERE j.id=NEW.job_id AND j.owner_subject=NEW.owner_subject AND a.owner_subject=j.owner_subject AND a.source_id=j.source_id AND a.proposal_id=j.proposal_id AND a.table_id=j.table_id AND a.schema_id=j.schema_id AND a.base_revision=j.base_revision AND a.base_snapshot_id=j.base_snapshot_id AND p.processed_rows=NEW.processed_rows AND p.valid_rows=NEW.valid_rows AND p.rejected_rows=NEW.rejected_rows) THEN RAISE EXCEPTION 'validation scope or accounting mismatch' USING ERRCODE='23514'; END IF;
 IF NEW.quarantined_rows<>(SELECT coalesce(sum(rejected_rows),0) FROM ingestion.quarantine_files WHERE attempt_id=NEW.attempt_id) THEN RAISE EXCEPTION 'quarantine accounting mismatch' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_validation_result BEFORE INSERT ON ingestion.validation_results FOR EACH ROW EXECUTE FUNCTION ingestion.check_validation_result();
CREATE TRIGGER immutable_record BEFORE UPDATE ON ingestion.validation_results FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
