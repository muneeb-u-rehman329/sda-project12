CREATE TABLE atlas.schema_documents (
 table_id uuid NOT NULL, schema_id uuid PRIMARY KEY, path text NOT NULL UNIQUE,
 sha256 text NOT NULL CHECK(sha256 ~ '^[0-9a-f]{64}$'),
 bytes bigint NOT NULL CHECK(bytes BETWEEN 1 AND 8388608),
 FOREIGN KEY(table_id,schema_id) REFERENCES atlas.schema_versions(table_id,id),
 CHECK(path='tables/'||table_id::text||'/schemas/'||schema_id::text||'.json')
);
CREATE TRIGGER immutable_schema_document BEFORE UPDATE ON atlas.schema_documents FOR EACH ROW EXECUTE FUNCTION atlas.reject_metadata_update();
ALTER TABLE atlas.snapshot_preparations DROP CONSTRAINT snapshot_preparations_row_count_check;
ALTER TABLE atlas.snapshot_preparations DROP CONSTRAINT snapshot_preparations_file_count_check;
ALTER TABLE atlas.snapshot_preparations ADD COLUMN operation text NOT NULL DEFAULT 'append' CHECK(operation IN ('append','schema'));
ALTER TABLE atlas.snapshot_preparations ADD CHECK(row_count>=0 AND file_count BETWEEN 0 AND 10000 AND (operation='schema' OR (row_count>0 AND file_count>0)));
