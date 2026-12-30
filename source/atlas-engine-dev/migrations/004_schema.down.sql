ALTER TABLE atlas.snapshot_preparations DROP COLUMN operation;
ALTER TABLE atlas.snapshot_preparations ADD CHECK(row_count>0);
ALTER TABLE atlas.snapshot_preparations ADD CHECK(file_count BETWEEN 1 AND 10000);
DROP TABLE atlas.schema_documents;
