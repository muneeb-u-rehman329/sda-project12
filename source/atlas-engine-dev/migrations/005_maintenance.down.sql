DROP TABLE atlas.gc_events;
DROP TABLE atlas.orphan_observations;
ALTER TABLE atlas.reader_leases DROP COLUMN fence;
ALTER TABLE atlas.snapshot_preparations DROP CONSTRAINT snapshot_preparations_operation_check;
ALTER TABLE atlas.snapshot_preparations ADD CHECK(operation IN ('append','schema'));
ALTER TABLE atlas.snapshot_preparations DROP CONSTRAINT maintenance_inventory_bounds;
ALTER TABLE atlas.snapshot_preparations ADD CHECK(row_count>=0 AND file_count BETWEEN 0 AND 10000 AND (operation='schema' OR (row_count>0 AND file_count>0)));
