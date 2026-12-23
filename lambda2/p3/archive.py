"""Replay the immutable G01 source by original partition and offset, without a Kafka publish."""
from contextlib import closing
from hashlib import sha256
import json

from M11 import store
from M13.events import instant
from M14 import worker
from .common import STATE, OUT, base, owner, passed, require

CLEAN = STATE/"archive.sqlite"


def replay():
    proof = json.loads((OUT.parent/"p2/01-raw.json").read_bytes())
    require(proof["status"]=="PASS","Unverified recovery source")
    store.initialize(CLEAN)
    with closing(base.ro(base.STATE/"raw.sqlite")) as src,closing(store.connect(CLEAN)) as db:
        worker.initialize(db)
        db.executescript("""
        CREATE TABLE IF NOT EXISTS clean(t INTEGER,sid INTEGER,body BLOB,PRIMARY KEY(t,sid)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS cut(p PRIMARY KEY,n);
        """)
        for p in range(3):
            target = proof["offsets"][str(p)]
            h = sha256()
            cur = src.execute("SELECT off,sid,raw FROM journal WHERE p=? AND stream=? AND archived=1 ORDER BY off",
                              (p,base.OLD))
            n = target["first"]
            saved = dict(db.execute("SELECT p,n FROM cut")).get(p,n)
            while batch := cur.fetchmany(4000):
                with db:
                    for off,sid,body in batch:
                        require(n==off,"Raw gap")
                        h.update(off.to_bytes(8,"big")+sha256(body).digest())
                        n+=1
                        if off>=saved:
                            worker.accept(db,"G02",body,str(sid).encode())
                    if n<=saved:
                        continue
                    def outputs():
                        for payload, in db.execute("SELECT payload FROM m14_queue ORDER BY id"):
                            doc = json.loads(payload)
                            yield int(instant(doc["event_time"]).timestamp())//60,doc["sensor_id"],payload
                    db.executemany("INSERT INTO clean VALUES(?,?,?)",outputs())
                    db.execute("DELETE FROM m14_queue")
                    db.execute("INSERT OR REPLACE INTO cut VALUES(?,?)",(p,n))
            require(n==target["last"]+1 and h.hexdigest()==target["digest"],"Source drift")
            print("Raw verified",p,n)
        count,minutes,ids = db.execute("SELECT count(*),count(distinct t),count(distinct sid) FROM clean").fetchone()
        require((count,minutes,ids)==(799020,180,4439) and
                db.execute("SELECT count(*) FROM m14_seen").fetchone()[0]==count,"G02 replay mismatch")
        passed("01-archive",source=proof["records"],keys=count,duplicates=proof["records"]-count,
               minutes=minutes,sensors=ids,positions=dict(db.execute("SELECT * FROM cut")))


if __name__=="__main__":
    with owner("archive"):
        replay()
