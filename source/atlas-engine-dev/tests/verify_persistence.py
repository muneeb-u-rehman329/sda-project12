"""Run after independently recreating both infrastructure containers."""
import hashlib
from atlas.connections import db, storage
BUCKET="atlas-smoke"; KEY="phase02a-persistence-marker"; PAYLOAD=b"atlas-isolated-phase02a-v1"
with db() as c:
    assert c.execute("SELECT value FROM atlas_smoke.markers WHERE id=%s",(KEY,)).fetchone()==(PAYLOAD.decode(),)
print("PASS: committed PostgreSQL marker survived recreation")
s=storage()
r=s.get_object(BUCKET,KEY)
try: assert hashlib.sha256(r.read()).digest()==hashlib.sha256(PAYLOAD).digest()
finally:r.close();r.release_conn()
print("PASS: object checksum survived recreation")
