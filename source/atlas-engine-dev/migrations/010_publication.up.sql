CREATE TABLE ingestion.publication_runs (
 id uuid PRIMARY KEY, owner_subject text NOT NULL, job_id uuid NOT NULL, attempt_id uuid NOT NULL,
 transaction_id uuid NOT NULL UNIQUE REFERENCES atlas.transactions(id),
 generation integer NOT NULL CHECK(generation BETWEEN 1 AND 4),
 fence uuid NOT NULL UNIQUE, expires_at timestamptz NOT NULL,
 state text NOT NULL DEFAULT 'ACTIVE' CHECK(state IN ('ACTIVE','ABORTED','COMMITTED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 UNIQUE(job_id,generation),
 FOREIGN KEY(owner_subject,job_id,attempt_id) REFERENCES ingestion.attempts(owner_subject,job_id,id)
);
CREATE UNIQUE INDEX one_active_publication ON ingestion.publication_runs(job_id) WHERE state='ACTIVE';
CREATE FUNCTION ingestion.check_publication() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='UPDATE' THEN
 IF (to_jsonb(NEW)-'state'-'expires_at')<>(to_jsonb(OLD)-'state'-'expires_at') OR OLD.state<>'ACTIVE' OR (NEW.state='ACTIVE' AND (OLD.expires_at<=clock_timestamp() OR NEW.expires_at<OLD.expires_at)) THEN RAISE EXCEPTION 'invalid publication transition' USING ERRCODE='23514'; END IF;
 ELSE
 IF NEW.state<>'ACTIVE' OR NOT EXISTS(SELECT 1 FROM ingestion.jobs j JOIN ingestion.attempts a ON a.job_id=j.id JOIN ingestion.validation_results r ON r.attempt_id=a.id JOIN atlas.transactions t ON t.id=NEW.transaction_id WHERE j.id=NEW.job_id AND j.owner_subject=NEW.owner_subject AND j.state='VALIDATED' AND NOT j.cancel_requested AND a.id=NEW.attempt_id AND a.state='VALIDATED' AND r.outcome='ACCEPTED' AND t.table_id=j.table_id AND t.owner_subject=j.owner_subject AND t.base_snapshot_id=j.base_snapshot_id AND t.operation='append' AND t.state='OPEN') THEN RAISE EXCEPTION 'publication scope mismatch' USING ERRCODE='23514'; END IF;
 END IF;
 IF NEW.state='ACTIVE' AND (NEW.expires_at<=clock_timestamp() OR NEW.expires_at>clock_timestamp()+interval '45 seconds') THEN RAISE EXCEPTION 'invalid publication expiry' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER check_publication BEFORE INSERT OR UPDATE ON ingestion.publication_runs FOR EACH ROW EXECUTE FUNCTION ingestion.check_publication();
CREATE FUNCTION ingestion.require_atomic_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF EXISTS(SELECT 1 FROM ingestion.publication_runs p WHERE p.transaction_id=NEW.transaction_id) AND NOT EXISTS(
 SELECT 1 FROM ingestion.publication_runs p JOIN ingestion.receipts r ON r.transaction_id=p.transaction_id AND r.job_id=p.job_id AND r.attempt_id=p.attempt_id JOIN ingestion.jobs j ON j.id=p.job_id JOIN ingestion.attempts a ON a.id=p.attempt_id JOIN ingestion.validation_results v ON v.attempt_id=a.id
 WHERE p.transaction_id=NEW.transaction_id AND p.state='COMMITTED' AND j.state='SUCCEEDED' AND a.state='SUCCEEDED' AND a.transaction_id=NEW.transaction_id AND v.outcome='ACCEPTED' AND v.complete AND v.valid_rows=r.accepted_rows AND v.rejected_rows=r.rejected_rows
 ) THEN RAISE EXCEPTION 'managed commit requires atomic ingestion receipt' USING ERRCODE='23514'; END IF;
 RETURN NEW;
END $$;
CREATE CONSTRAINT TRIGGER require_atomic_receipt AFTER INSERT ON atlas.commit_records DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ingestion.require_atomic_receipt();
