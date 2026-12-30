DROP TABLE ingestion.schema_approvals;
DROP FUNCTION ingestion.check_approval();
ALTER TABLE ingestion.schema_proposals DROP COLUMN request_key, DROP COLUMN options;
