"""Idempotently provision buckets for the isolated private Atlas development UI."""
from atlas.parquet_storage import Objects
from atlas.ingestion import SOURCE_BUCKET, QUARANTINE_BUCKET


def main():
    for bucket in ("atlas-warehouse", SOURCE_BUCKET, QUARANTINE_BUCKET):
        Objects(bucket=bucket).ensure()
    print("Private Atlas development buckets are ready")


if __name__ == "__main__":
    main()
