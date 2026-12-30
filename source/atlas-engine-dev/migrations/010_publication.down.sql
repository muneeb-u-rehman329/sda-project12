DROP TRIGGER require_atomic_receipt ON atlas.commit_records;
DROP FUNCTION ingestion.require_atomic_receipt();
DROP TABLE ingestion.publication_runs;
DROP FUNCTION ingestion.check_publication();
