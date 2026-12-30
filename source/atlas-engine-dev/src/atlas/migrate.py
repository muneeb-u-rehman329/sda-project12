"""Transactional, checksummed local migrations. Down is deliberately test-only."""
import argparse,hashlib
from pathlib import Path
from atlas.connections import db

ROOT=Path(__file__).resolve().parents[2]/"migrations"
LOCK=470201
def migrate(conn, direction="up", root=ROOT):
    if direction not in ("up","down"):raise ValueError("invalid direction")
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(%s)",(LOCK,))
        conn.execute("CREATE TABLE IF NOT EXISTS public.atlas_migrations (version text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())")
        applied=dict(conn.execute("SELECT version,sha256 FROM public.atlas_migrations").fetchall())
        files=sorted(root.glob("*.up.sql"))
        known={p.name.removesuffix(".up.sql"):p for p in files}
        if set(applied)-set(known):raise RuntimeError("Unknown applied migration")
        for v,digest in applied.items():
            if hashlib.sha256(known[v].read_bytes()).hexdigest()!=digest:raise RuntimeError("Applied migration checksum mismatch")
        if direction=="down":
            name=conn.execute("SELECT current_database()").fetchone()[0]
            if not name.startswith("atlas_test_"):raise RuntimeError("Downgrade permitted only in disposable test databases")
            if applied:
                v=sorted(applied)[-1]
                conn.execute((root/(v+".down.sql")).read_text())
                conn.execute("DELETE FROM public.atlas_migrations WHERE version=%s",(v,))
            return
        for v,p in known.items():
            if v not in applied:
                conn.execute(p.read_text())
                conn.execute("INSERT INTO public.atlas_migrations(version,sha256) VALUES (%s,%s)",(v,hashlib.sha256(p.read_bytes()).hexdigest()))
def main():
    parser=argparse.ArgumentParser();parser.add_argument("direction",choices=["up","down"]);args=parser.parse_args()
    with db() as conn:migrate(conn,args.direction)
    print("Migration completed:",args.direction)
if __name__=="__main__":main()
