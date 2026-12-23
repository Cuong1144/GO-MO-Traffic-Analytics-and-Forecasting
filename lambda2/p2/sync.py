"""P2 initial copy, bounded catch-up, SQL readback and atomic promotion in the clone."""
from contextlib import closing
import fcntl
from hashlib import sha256
from itertools import zip_longest
import json
import subprocess
import sys
import time

import pymysql
from M11 import store
from . import history
from .schema import TABLES, connect, columns, quoted
from .common import OUT, STATE, V1, SOURCE, guard, require, passed, previous, ro, save

V2 = STATE.parent/"serving/dashboard.sqlite"
STACK = "/opt/gomo-v2/a4/lambda2/run.sh"


def select(table):
    cols = quoted(columns(table))
    order = quoted(TABLES[table][1].split())
    source = {"m16_release": "SELECT branch,id,total,received,manifest,done,rowid FROM m16_release",
              "correction": "SELECT "+cols+" FROM m17_revision"}.get(table, "SELECT "+cols+" FROM "+table)
    return source+" ORDER BY "+order, f"SELECT {cols} FROM d_{table} WHERE gen=%s ORDER BY {order}"


def active(c):
    c.execute("SELECT gen FROM publication WHERE slot=1")
    row = c.fetchone()
    return row[0] if row else 0


def promote(db,gen,prior):
    db.begin()
    try:
        with db.cursor() as c:
            c.execute("SELECT gen FROM publication WHERE slot=1 FOR UPDATE")
            record = c.fetchone()
            require((record[0] if record else 0)==prior,"Another publication won")
            c.execute("UPDATE generations SET stage='published' WHERE gen=%s AND stage='verified'",(gen,))
            require(c.rowcount==1,"Unverified or duplicate release")
            c.execute("INSERT INTO publication(slot,gen) VALUES(1,%s) ON DUPLICATE KEY UPDATE gen=%s,"
                      "published=CURRENT_TIMESTAMP(6)",(gen,gen))
        db.commit()
    except BaseException:
        db.rollback()
        raise


def sql_load(ref,db,gen):
    with db.cursor() as c:
        for table in TABLES:
            query,_ = select(table)
            cur = ref.execute(query)
            insert = f"INSERT INTO d_{table} VALUES ("+",".join(["%s"]*(1+len(columns(table))))+")"
            n = 0
            while rows := cur.fetchmany(1500):
                c.executemany(insert,[(gen,*r) for r in rows])
                n += len(rows)
                time.sleep(.012)
            print("Loaded",table,n)


def compare(ref,db,gen):
    report = {}
    for table in TABLES:
        query,target = select(table)
        h = sha256()
        n=0
        with db.cursor(pymysql.cursors.SSCursor) as c:
            c.execute(target,(gen,))
            for left,right in zip_longest(ref.execute(query),c):
                require(left is not None and right is not None and tuple(left)==tuple(right),
                        ("SQL mismatch",table,n))
                h.update(repr(tuple(left)).encode()+b"\n")
                n+=1
        report[table] = dict(n=n,sha256=h.hexdigest())
        print("Checked",table,n)
    return report


def cut(db):
    return dict(revision=db.execute("SELECT coalesce(max(revision),0) FROM minute_batch").fetchone()[0],
                streams=dict(db.execute("SELECT stream,count(*) FROM minute_batch GROUP BY stream")),
                ids=[r[0] for r in db.execute("SELECT id FROM forecast_release ORDER BY id")],
                offsets=[tuple(r) for r in db.execute("SELECT branch,p,n FROM m17_partition ORDER BY branch,p")])


def replay(cmd):
    result=subprocess.run(["bash",STACK,*cmd],capture_output=True,text=True,timeout=145)
    require(result.returncode==0,result.stderr[-800:])
    return json.loads(result.stdout)


def catch_up(db,initial,pinned,published,source=V1):
    # Take one finite cut. A new V1 backup also captures changed totals, W3 and pending releases.
    # Only the private staging file is replaced. Never chase a moving writer until it goes idle.
    markers = history.inventory()
    require(all(markers.get(k)==v for k,v in pinned.items()),"Published marker removed or changed")
    additions = {k:v for k,v in markers.items() if k not in pinned}
    with closing(ro(source)) as src:
        final = cut(src)
        if final != initial:
            prior = {tuple(r) for r in db.execute(
                "SELECT stream,event,checksum FROM minute_batch WHERE revision<=?",(initial["revision"],))}
            present = {tuple(r) for r in src.execute("SELECT stream,event,checksum FROM minute_batch")}
            require(prior<=present and set(initial["ids"])<=set(final["ids"]),"V1 history regressed")
            db.commit()
            src.backup(db,pages=2048)
            require(cut(db)==final,"Inconsistent V1 cut")
            history.aliases(db)
            published = history.load_hdfs(db,markers)
        elif additions:
            extra = history.load_hdfs(db,additions)
            for key in published:
                published[key].extend(extra[key])
    return final,markers,published


def prepare(path,probe):
    history.copy_db(V1,path)
    with closing(store.connect(path)) as db,closing(ro(SOURCE)) as old:
        a,b = cut(old),cut(db)
        expected = {tuple(r) for r in old.execute("SELECT stream,event,checksum FROM minute_batch")}
        current = {tuple(r) for r in db.execute("SELECT stream,event,checksum FROM minute_batch")}
        require(expected<=current and set(a["ids"])<=set(b["ids"]),"History regressed")
        history.aliases(db)
        pinned = history.inventory()
        save("hdfs-cut",pinned)
        print("Initial cut",a["revision"],b["revision"],len(pinned))
        with closing(ro(V2)) as src:
            initial = cut(src)
            for stream in initial["streams"]:
                history.append_minutes(db,src,stream)
        task = None
        if probe:
            require(replay(["status"])["can_publish"],"Enable P1 recovery first")
            task = subprocess.Popen(["bash",STACK,"publish","--stream",probe,"--minutes","32"],
                                    stdout=subprocess.DEVNULL,stderr=subprocess.PIPE,text=True)
        try:
            published = history.load_hdfs(db,pinned)
            print("HDFS",len(published["loaded"]),len(published["matched"]))
        finally:
            if task:
                _,log = task.communicate(timeout=120)
                require(task.returncode==0,log[-900:])
                (OUT/(probe+".log")).write_text(log)
        if probe:
            deadline = time.monotonic()+90
            while True:
                with closing(ro(V2)) as src:
                    n = src.execute("SELECT count(*) FROM minute_batch WHERE stream=?",("sim_"+probe,)).fetchone()[0]
                if n==31:
                    break
                require(time.monotonic()<deadline,"Replay did not reach 31 closed minutes")
                time.sleep(1)
        first = b
        b,markers,published = catch_up(db,first,pinned,published)
        delta = {}
        with closing(ro(V2)) as src:
            final = cut(src)
            require(initial["streams"].keys()<=final["streams"].keys(),"Missing replay stream")
            for stream in final["streams"]:
                history.append_minutes(db,src,stream)
                n = final["streams"][stream]-initial["streams"].get(stream,0)
                require(n>=0,"Replay moved backwards")
                if n:
                    delta[stream]=n
                require(history.append_minutes(db,src,stream)==0,"Repeated delta")
            if probe:
                require(delta.get("sim_"+probe)==31,"Missing V2 catch-up")
        # Keep HDFS additions and V2 replay streams queryable. Preserve the V1 default stream.
        with db:
            latest = db.execute("SELECT max(revision) FROM minute_batch").fetchone()[0]
            db.execute("UPDATE minute_batch SET revision=revision-? WHERE revision>?",(latest+1,b["revision"]))
        hours = history.enrich(db)
        return dict(p0=a,sqlite_initial=first,sqlite=b,initial=initial,shadow=final,delta=delta,
                    markers_initial=pinned,markers=markers,
                    hdfs=published,m08=hours,reference=path.name,probe=probe)


def sync(probe=False):
    guard()
    previous("03-schema")
    lock = (STATE/"import.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    serial = str(time.time_ns())
    path = STATE/("cut-"+serial+".sqlite")
    info = prepare(path,"p2_"+serial if probe else "")
    save("cut-"+serial,info)
    with closing(ro(path)) as ref,connect("load") as db,db.cursor() as c:
        prior = active(c)
        c.execute("INSERT INTO generations(cut,stage) VALUES(%s,'loading')",(json.dumps(info),))
        gen = c.lastrowid
        try:
            promote(db,gen,prior)
        except ValueError:
            require(active(c)==prior,"Partial load visible")
        else:
            raise RuntimeError("Published an unverified generation")
        sql_load(ref,db,gen)
        hashes = compare(ref,db,gen)
        require(active(c)==prior,"Overlapping publication")
        c.execute("UPDATE generations SET stage='verified' WHERE gen=%s AND stage='loading'",(gen,))
        promote(db,gen,prior)
        require(active(c)==gen,"Missing generation")
        with connect("read") as rd,rd.cursor() as rc:
            for table in TABLES:
                rc.execute("SELECT COUNT(*) FROM "+table)
                require(rc.fetchone()[0]==hashes[table]["n"],"Reader sees partial data")
        passed("04-sync",generation=gen,prior=prior,reference=path.name,cut="cut-"+serial,
               delta=info["delta"],matched=info["hdfs"]["matched"],hashes=hashes,
               owners=[tuple(r) for r in ref.execute("SELECT * FROM stream_owner ORDER BY stream,kind")])


if __name__=="__main__":
    sync("--probe" in sys.argv)
