"""Bounded private worker supervisor; no permanent service started in 03F."""
import argparse,json,os,subprocess,sys,time
from dataclasses import asdict
from uuid import UUID
import psycopg
from atlas.jobs import Jobs,Claim,LeaseLost
from atlas.parquet_storage import Objects

def connect():
    name=os.environ.get("ATLAS_WORKER_DB","atlas_dev")
    if name!="atlas_dev" and not name.startswith("atlas_test_"):raise ValueError("Invalid worker database")
    return psycopg.connect(host=os.environ["ATLAS_DB_HOST"],dbname=name,user="atlas_dev",password=os.environ["ATLAS_DB_PASSWORD"],autocommit=True,connect_timeout=5)
def child():
    d=json.load(sys.stdin)
    for k in ("job_id","attempt_id","approval_id","fence"):d[k]=UUID(d[k])
    with connect() as c:
        test=c.info.dbname.startswith("atlas_test_")
        s=Objects(bucket=os.environ["ATLAS_WORKER_SOURCE"]) if test else None
        q=Objects(bucket=os.environ["ATLAS_WORKER_QUARANTINE"]) if test else None
        r=Jobs(c).execute(Claim(**d),s,q)
        print(json.dumps({"job_id":str(r["id"]),"state":r["state"],"attempts":len(r["attempts"])}),flush=True)
def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(timeout=2)
        except subprocess.TimeoutExpired:p.kill();p.wait()
def supervise(claim,deadline):
    p=subprocess.Popen([sys.executable,"-m","atlas.job_worker","--child"],stdin=subprocess.PIPE,text=True)
    try:
        p.stdin.write(json.dumps(asdict(claim),default=str));p.stdin.close()
        end=time.monotonic()+deadline
        with connect() as c:
            repo=Jobs(c)
            while p.poll() is None:
                r=repo.status(claim.owner,claim.job_id)
                cancelled=r["cancel_requested"]
                if cancelled or time.monotonic()>=end:
                    stop(p)
                    try:r=repo.finish(claim,error="CANCELLED" if cancelled else "TRANSIENT")
                    except LeaseLost:r=repo.status(claim.owner,claim.job_id)
                    print(json.dumps({"job_id":str(claim.job_id),"state":r["state"],"reason":"CANCELLED" if cancelled else "DEADLINE"}),flush=True)
                    return 0 if cancelled else 124
                time.sleep(.25)
        return p.returncode
    finally:stop(p)
def main():
    p=argparse.ArgumentParser();p.add_argument("--child",action="store_true");p.add_argument("--worker",default="atlas-worker-1");p.add_argument("--deadline",type=int,default=300);p.add_argument("--loop",action="store_true");p.add_argument("--max-jobs",type=int);a=p.parse_args()
    if a.child:child();return
    if not 1<=a.deadline<=600 or (a.max_jobs is not None and (not a.loop or not 1<=a.max_jobs<=1000)):raise ValueError("Invalid supervisor configuration")
    completed=0
    while True:
        with connect() as c:claim=Jobs(c).claim(a.worker)
        if not claim:
            if not a.loop:print('{"state":"IDLE"}');return
            time.sleep(1);continue
        rc=supervise(claim,a.deadline);completed+=1
        if not a.loop:raise SystemExit(rc)
        if a.max_jobs is not None and completed>=a.max_jobs:return
        if rc:time.sleep(1)
if __name__=="__main__":main()
