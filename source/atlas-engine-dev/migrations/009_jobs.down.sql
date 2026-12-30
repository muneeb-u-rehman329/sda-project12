DROP TABLE ingestion.job_control;
DROP FUNCTION ingestion.guard_control();
DROP INDEX ingestion.one_active_attempt;
DROP INDEX ingestion.one_active_table_job;
CREATE UNIQUE INDEX one_active_attempt ON ingestion.attempts(job_id) WHERE state IN ('RUNNING','STAGED','COMMITTING');
CREATE UNIQUE INDEX one_active_table_job ON ingestion.jobs(table_id) WHERE state IN ('RUNNING','STAGED','COMMITTING');
ALTER TABLE ingestion.jobs DROP CONSTRAINT jobs_state_check;
ALTER TABLE ingestion.jobs ADD CONSTRAINT jobs_state_check CHECK(state IN ('QUEUED','RUNNING','STAGED','COMMITTING','SUCCEEDED','FAILED','CANCELLED','CONFLICTED'));
ALTER TABLE ingestion.attempts DROP CONSTRAINT attempts_state_check;
ALTER TABLE ingestion.attempts ADD CONSTRAINT attempts_state_check CHECK(state IN ('RUNNING','STAGED','COMMITTING','SUCCEEDED','FAILED','CANCELLED','CONFLICTED'));
CREATE OR REPLACE FUNCTION ingestion.guard_job() RETURNS trigger LANGUAGE plpgsql AS $$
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
CREATE OR REPLACE FUNCTION ingestion.check_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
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
