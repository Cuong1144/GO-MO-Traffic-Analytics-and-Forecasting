"""Replay the frozen G01 archive with its original offsets into the V2 namespace only."""
from contextlib import closing
from hashlib import sha256
import json
import re
import shutil
from .common import OLD, ROOT, STATE, OUT, files, get, guard, passed, require, ro, sha
from M11 import store
from M16 import raw

DAY = "/stream="+OLD+"/year=2022/month=01/day=08"
DEST = ROOT+"/raw"


def chunks(base):
    for hour in ("10","11","12"):
        folder = base+DAY+"/hour="+hour
        listing = [r["pathSuffix"] for r in files(folder)]
        if base==DEST:
            require(not any("READY" in f or "OWNER" in f for f in listing),"Unexpected handoff")
        receipts = sorted(f for f in listing if re.fullmatch(r"_p[0-2]-[0-9]+-[0-9]+\.json",f))
        require({f[1:]+"l" for f in receipts}=={f for f in listing if f.endswith(".jsonl")},"Orphan Raw")
        for receipt in receipts:
            info = json.loads(get(folder+"/"+receipt))
            payload = get(folder+"/"+receipt[1:]+"l")
            p, offsets = info["partition"],info["offsets"]
            rows = payload.splitlines()
            require(receipt==f"_p{p}-{offsets[0]}-{offsets[-1]}.json" and info["sha256"]==sha(payload)
                    and len(rows)==len(offsets) and offsets==sorted(set(offsets)),receipt)
            yield p,offsets,rows


def replay():
    guard()
    source = STATE/"raw.sqlite"
    store.initialize(source)
    frozen = STATE/"p0-raw.sqlite"
    if not frozen.exists():
        shutil.copyfile(OUT.parent/"p0/raw.sqlite",frozen)
    digest = sha256()
    with frozen.open("rb") as fp:
        while chunk := fp.read(4*1024**2):
            digest.update(chunk)
    require(digest.hexdigest()==json.loads((OUT.parent/"p0/restore.json").read_bytes())["db"]["raw.sqlite"]["sha256"],
            "Wrong P0 Raw snapshot")
    with closing(store.connect(source)) as db, closing(ro(frozen)) as ref:
        raw.initialize(db)
        db.execute("CREATE TEMP TABLE checked(p,off,PRIMARY KEY(p,off)) WITHOUT ROWID")
        for i,(p,offsets,records) in enumerate(chunks("/gomo/stream/raw")):
            known = {r[0]:r[1] for r in ref.execute(
                "SELECT off,raw FROM journal WHERE p=? AND off BETWEEN ? AND ? AND stream=? AND archived=1",
                (p,offsets[0],offsets[-1],OLD))}
            with db:
                for off,data in zip(offsets,records,strict=True):
                    require(known.get(off)==data,"Frozen journal mismatch")
                    db.execute("INSERT INTO checked VALUES(?,?)",(p,off))
                    raw.stage(db,p,off,data)
            if i%40==0:
                print("G01 receipts",i,flush=True)
        require(db.execute("SELECT count(*) FROM checked").fetchone()[0]==
                ref.execute("SELECT count(*) FROM journal WHERE stream=?",(OLD,)).fetchone()[0]==803459,
                "Missing archived source")
        raw.archive_pending(db,DEST)
        require(db.execute("SELECT count(*) FROM handed").fetchone()[0]==0,"Unexpected Flume handoff")
        db.execute("CREATE TEMP TABLE verified(p,off,PRIMARY KEY(p,off)) WITHOUT ROWID")
        for p,offsets,records in chunks(DEST):
            matches = {r[0]:r[1] for r in db.execute(
                "SELECT off,raw FROM journal WHERE p=? AND off BETWEEN ? AND ? AND archived=1",
                (p,offsets[0],offsets[-1]))}
            with db:
                for off,data in zip(offsets,records,strict=True):
                    require(matches.get(off)==data,"Offset or payload mismatch")
                    db.execute("INSERT INTO verified VALUES(?,?)",(p,off))
        for left,right in (("checked","verified"),("verified","checked")):
            require(not db.execute(f"SELECT * FROM {left} EXCEPT SELECT * FROM {right} LIMIT 1").fetchone(),
                    "Missing offset")
        db.execute("PRAGMA temp_store=FILE")
        counts = db.execute("""SELECT count(*),sum(n-1),sum(conflicts>1) FROM
            (SELECT count(*) n,count(DISTINCT eid) conflicts FROM journal
             GROUP BY stream,hour,minute,sid)""").fetchone()
        require(tuple(counts)==(799020,4439,0),tuple(counts))
        digests = {}
        for p in range(3):
            h = sha256()
            for off,raw_bytes in db.execute("SELECT off,raw FROM journal WHERE p=? ORDER BY off",(p,)):
                h.update(off.to_bytes(8,"big")+sha256(raw_bytes).digest())
            bounds = db.execute("SELECT min(off),max(off),count(*) FROM journal WHERE p=?",(p,)).fetchone()
            digests[p]=dict(first=bounds[0],last=bounds[1],n=bounds[2],digest=h.hexdigest())
        passed("01-raw",offsets=digests,records=803459,unique=counts[0],replayed=counts[1],
               conflicts=counts[2],different=0,handoffs=0,root=DEST)


if __name__=="__main__":
    replay()
