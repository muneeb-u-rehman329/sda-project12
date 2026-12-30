-- Durable staging reservation. A batch is not a committed snapshot.
CREATE TABLE atlas.storage_batches (
 transaction_id uuid PRIMARY KEY, table_id uuid NOT NULL, schema_id uuid NOT NULL,
 state text NOT NULL CHECK(state IN ('WRITING','READY','FAILED')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 finished_at timestamptz,
 row_count bigint NOT NULL DEFAULT 0 CHECK(row_count>=0),
 file_count integer NOT NULL DEFAULT 0 CHECK(file_count BETWEEN 0 AND 1000),
 FOREIGN KEY(table_id,transaction_id) REFERENCES atlas.transactions(table_id,id),
 FOREIGN KEY(table_id,schema_id) REFERENCES atlas.schema_versions(table_id,id),
 UNIQUE(table_id,transaction_id),
 CHECK((state='WRITING' AND finished_at IS NULL) OR (state<>'WRITING' AND finished_at IS NOT NULL))
);
CREATE TABLE atlas.staged_files (
 table_id uuid NOT NULL, transaction_id uuid NOT NULL, file_id uuid NOT NULL UNIQUE,
 ordinal integer NOT NULL CHECK(ordinal BETWEEN 0 AND 999),
 PRIMARY KEY(transaction_id,ordinal),
 FOREIGN KEY(table_id,transaction_id) REFERENCES atlas.storage_batches(table_id,transaction_id),
 FOREIGN KEY(table_id,file_id) REFERENCES atlas.data_files(table_id,id)
);
