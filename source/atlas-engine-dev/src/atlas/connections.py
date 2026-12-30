"""Isolated infrastructure adapters; no production defaults or external endpoints."""
import os
import psycopg
from minio import Minio

def db():
    return psycopg.connect(host=os.environ["ATLAS_DB_HOST"], dbname="atlas_dev",
        user="atlas_dev", password=os.environ["ATLAS_DB_PASSWORD"], connect_timeout=5)

def storage():
    return Minio(os.environ["ATLAS_STORAGE_ENDPOINT"], access_key=os.environ["ATLAS_STORAGE_ACCESS"],
        secret_key=os.environ["ATLAS_STORAGE_SECRET"], secure=False)
