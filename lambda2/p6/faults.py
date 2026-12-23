"""P6 fault drills on a bounded W1 delivery queue. Never stop a shared service."""
from contextlib import closing
import json
import socket
import sqlite3
import time
import pymysql
import numpy as np
from M16.raw import store
from M17.monitor import risk
from lambda2.p2.schema import SOCKET
from lambda2.p3.ring import unpack
from .common import STATE,OUT,RUN,base,require,owner,digest,previous,passed,append

LIMIT = 3
DATABASE = "gomo_"+RUN
PATH = "/gomo/v2/"+RUN+"/w1/"


def send(q,destination,t,body):
    sig = digest(body)
    with q:
        row = q.execute("SELECT sig FROM pending WHERE dst=? AND t=?",(destination,t)).fetchone()
        if row:
            require(row[0]==sig,"Conflicting W1")
            return True
        if q.execute("SELECT count(*) FROM pending WHERE dst=?",(destination,)).fetchone()[0]>=LIMIT:
            return False
        q.execute("INSERT INTO pending VALUES(?,?,?,?)",(destination,t,sig,body))
    return True


def drain(q,destination,offline):
    for t,sig,body in q.execute("SELECT t,sig,body FROM pending WHERE dst=? ORDER BY t",(destination,)).fetchall():
        require(sig==digest(body),"Queue corruption")
        if offline:
            try:
                with socket.create_connection(("127.0.0.1",1),timeout=1):
                    raise ValueError("Expected closed probe endpoint")
            except ConnectionRefusedError:
                append("alerts",dict(service=destination,issue="unreachable",minute=t))
                return False
        if destination=="hdfs":
            path = PATH+str(t)+".bin"
            store(path,body)
            require(base.get(path)==body,"HDFS readback")
        else:
            with pymysql.connect(unix_socket=SOCKET,user="root",autocommit=True) as con,con.cursor() as c:
                c.execute("SELECT @@port")
                require(c.fetchone()==(13306,),"Wrong server")
                c.execute("CREATE DATABASE IF NOT EXISTS "+DATABASE)
                c.execute("USE "+DATABASE)
                c.execute("CREATE TABLE IF NOT EXISTS w1(t BIGINT PRIMARY KEY,sig CHAR(64),body MEDIUMBLOB) ENGINE=InnoDB")
                c.execute("INSERT IGNORE INTO w1 VALUES(%s,%s,%s)",(t,sig,body))
                c.execute("SELECT sig,body FROM w1 WHERE t=%s",(t,))
                require(c.fetchone()==(sig,body),"MySQL readback")
        with q:
            q.execute("DELETE FROM pending WHERE dst=? AND t=?",(destination,t))
    return True


def test():
    previous("fast")
    with closing(base.ro(STATE/"fast.sqlite")) as src:
        rows = list(src.execute("SELECT t,body FROM outbox ORDER BY t LIMIT 4"))
        meta,series = unpack(rows[0][1])
        require(len(meta["ids"])==4439,"Axis")
        mask = np.ones(4439,dtype=bool)
        mask[:1000] = False
        from lambda2.p3 import ring
        from M13.events import FIELDS
        samples = [dict(sensor_id=sid,**{k:float(row[j*2+1]) if row[j*2+2] else None
                    for j,k in enumerate(FIELDS)}) for sid,row,keep in zip(meta["ids"],series[0],mask) if keep]
        partial = ring.frame(meta["ids"],samples)
        require(not partial[:1000].any() and partial[-1,0]==3439 and partial[-1,0]/4439<.8,"Lost region")
        require(not ring.frame(meta["ids"],[]).any(),"Empty minute")
    path = STATE/"delivery.sqlite"
    with closing(sqlite3.connect(path)) as q:
        q.execute("CREATE TABLE IF NOT EXISTS pending(dst,t,sig,body,PRIMARY KEY(dst,t))")
        for dest in ("mysql","hdfs"):
            for row in rows[:3]:
                require(send(q,dest,*row) and send(q,dest,*row),"Lost enqueue")
            require(not drain(q,dest,True) and not send(q,dest,*rows[-1]),"Backpressure")
    resume = {}
    with closing(sqlite3.connect(path)) as q:
        for dest in ("mysql","hdfs"):
            start = time.monotonic()
            require(q.execute("SELECT count(*) FROM pending WHERE dst=?",(dest,)).fetchone()[0]==LIMIT,"Queue lost")
            require(drain(q,dest,False) and send(q,dest,*rows[-1]) and drain(q,dest,False),"Recovery")
            resume[dest] = time.monotonic()-start
            require(send(q,dest,*rows[0]) and drain(q,dest,False),"Retry")
        require(not q.execute("SELECT * FROM pending").fetchone(),"Backlog")
    sample = dict(committed=10,end=20,begin=0,lag=10,retention_ms=86400000,retention_bytes=10000)
    flags = risk(sample,70000000,8200,.8)
    require(set(flags)=={"retention_time","retention_size"} and
            "retention_gap" in risk(dict(sample,begin=11),0,0,.8),"Retention")
    passed("03-faults",limit=LIMIT,alerts=2,backlog=0,readback_each=4,recovery_s=resume,
           region_missing=1000,valid=3439,retention=flags,gap_blocked=True)


if __name__=="__main__":
    with owner("faults"):
        test()
