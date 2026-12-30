ALTER TABLE atlas.snapshot_preparations DROP CONSTRAINT snapshot_preparations_operation_check;
ALTER TABLE atlas.snapshot_preparations ADD CHECK(operation IN ('append','schema','compact','restore'));
ALTER TABLE atlas.reader_leases ADD COLUMN fence uuid NOT NULL DEFAULT gen_random_uuid();
CREATE TABLE atlas.orphan_observations (
 table_id uuid NOT NULL REFERENCES atlas.tables(id), path text NOT NULL,
 etag text NOT NULL, bytes bigint NOT NULL CHECK(bytes>=0),
 first_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(table_id,path)
);
CREATE TABLE atlas.gc_events (
 id uuid PRIMARY KEY, table_id uuid NOT NULL REFERENCES atlas.tables(id),
 path text NOT NULL, state text NOT NULL CHECK(state IN ('INTENT','DELETED','FAILED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
DO $$ DECLARE n text; BEGIN
 SELECT conname INTO STRICT n FROM pg_constraint WHERE conrelid='atlas.snapshot_preparations'::regclass AND contype='c' AND pg_get_constraintdef(oid) LIKE '%row_count%' AND pg_get_constraintdef(oid) LIKE '%operation%' AND pg_get_constraintdef(oid) LIKE '%file_count%';
 EXECUTE format('ALTER TABLE atlas.snapshot_preparations DROP CONSTRAINT %I',n);
END $$;
ALTER TABLE atlas.snapshot_preparations ADD CONSTRAINT maintenance_inventory_bounds CHECK(row_count>=0 AND file_count BETWEEN 0 AND 10000 AND (operation IN ('schema','restore') OR (row_count>0 AND file_count>0)));
