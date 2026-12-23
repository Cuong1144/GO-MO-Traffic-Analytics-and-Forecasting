"""G03 W1 checkpoint. Per ID and network: received, three (sum,valid) pairs."""
import json
import zlib
from hashlib import sha256

import numpy as np
from M09.common import MADRID
from M11.store import means
from M13.events import FIELDS, instant, encode
from M14.windows import timestamp

SIZES = (5,15,30,60)
LABELS = ("minute","5","15","30","60","day")
DT = "<f8"


def day(t):
    return timestamp(t).astimezone(MADRID).date().isoformat()


def init(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS ring(stream,slot,t,body,PRIMARY KEY(stream,slot));
        CREATE TABLE IF NOT EXISTS head(stream PRIMARY KEY,t,ids,daily);
        CREATE TABLE IF NOT EXISTS position(stream,p,n,PRIMARY KEY(stream,p));
        CREATE TABLE IF NOT EXISTS outbox(stream,t,version,body,delivered DEFAULT 0,PRIMARY KEY(stream,t));
        CREATE TABLE IF NOT EXISTS input(stream,t,sid,eid,body,PRIMARY KEY(stream,t,sid)) WITHOUT ROWID;
    """)


def stage(db,item):
    if item["interval_min"]!=1:
        return
    identity = item["stream_id"],int(instant(item["event_time"]).timestamp())//60,item["sensor_id"]
    old = db.execute("SELECT eid FROM input WHERE stream=? AND t=? AND sid=?",identity).fetchone()
    if old:
        if old[0]!=item["event_id"]:
            raise ValueError("Conflicting Clean")
        return
    if db.execute("SELECT 1 FROM head WHERE stream=? AND t>=?",identity[:2]).fetchone():
        raise ValueError("late_after_close")
    db.execute("INSERT INTO input VALUES(?,?,?,?,?)",(*identity,item["event_id"],encode(item)))


def frame(ids,records):
    index = {sid:i for i,sid in enumerate(ids)}
    values = np.zeros((len(ids)+1,7),dtype=DT)
    for item in records:
        i = index[item["sensor_id"]]
        if values[i,0]:
            raise ValueError("Repeated input")
        values[i,0] = 1
        for j,name in enumerate(FIELDS):
            x = item[name]
            if x is not None:
                values[i,1+2*j:3+2*j] = x,1
    values[-1] = values[:-1].sum(axis=0)
    return values


class Ring:
    def __init__(self,db,stream,ids):
        self.stream = stream
        self.ids = sorted(ids)
        if not self.ids or len(set(ids))!=len(ids):
            raise ValueError("Invalid catalog")
        self.t = None
        self.daily = np.zeros((len(ids)+1,7),dtype=DT)
        self.sums = np.zeros((4,*self.daily.shape),dtype=DT)
        self.slots = {}
        row = db.execute("SELECT t,ids,daily FROM head WHERE stream=?",(stream,)).fetchone()
        if row:
            self.t,stored,data = row
            if json.loads(stored)!=self.ids:
                raise ValueError("Catalog changed inside replay")
            self.daily[:] = np.frombuffer(data,DT).reshape(self.daily.shape)
            for t,data in db.execute("SELECT t,body FROM ring WHERE stream=? ORDER BY t",(stream,)):
                a = np.frombuffer(data,DT).reshape(self.daily.shape)
                self.slots[t] = a
                for j,width in enumerate(SIZES):
                    if self.t-width<t<=self.t:
                        self.sums[j]+=a
            if not self.slots or sorted(self.slots)!=list(range(min(self.slots),self.t+1)) or len(self.slots)>60:
                raise ValueError("Invalid history")

    def advance(self,db,t,values,positions):
        if not db.in_transaction or (self.t is not None and t!=self.t+1):
            raise ValueError("Require an atomic, contiguous minute. Materialize gaps explicitly.")
        if self.t is not None and day(t)!=day(self.t):
            self.daily.fill(0)
        self.daily+=values
        for j,width in enumerate(SIZES):
            if t-width in self.slots:
                self.sums[j]-=self.slots[t-width]
            self.sums[j]+=values
        self.slots.pop(t-60,None)
        self.slots[t] = values.copy()
        self.t = t
        db.execute("INSERT OR REPLACE INTO ring VALUES(?,?,?,?)",(self.stream,t%60,t,values.tobytes()))
        db.execute("INSERT OR REPLACE INTO head VALUES(?,?,?,?)",
                   (self.stream,t,encode(self.ids),self.daily.tobytes()))
        for p,n in positions.items():
            db.execute("""INSERT INTO position VALUES(?,?,?) ON CONFLICT(stream,p)
                DO UPDATE SET n=excluded.n WHERE n<=excluded.n""",(self.stream,p,n))
            if db.execute("SELECT changes()").fetchone()[0]!=1:
                raise ValueError("Regressing offset")
        # Each minute is independently decodable. Counts distinguish unknown from a real zero.
        meta = encode(dict(stream=self.stream,t=t,ids=self.ids,day=day(t),labels=LABELS,
                           offsets=positions,schema_version=1))
        data = np.stack([values,*self.sums,self.daily]).astype(DT,copy=False)
        payload = zlib.compress(meta+b"\n"+data.tobytes(),1)
        version = sha256(payload).hexdigest()
        db.execute("INSERT INTO outbox(stream,t,version,body) VALUES(?,?,?,?)",(self.stream,t,version,payload))
        return data


def unpack(payload):
    header,data = zlib.decompress(payload).split(b"\n",1)
    meta = json.loads(header)
    if meta["schema_version"]!=1 or meta["labels"]!=list(LABELS):
        raise ValueError("Unexpected W1 schema")
    return meta,np.frombuffer(data,DT).reshape(len(LABELS),len(meta["ids"])+1,7)


def stats(payload,sid=-1):
    meta,data = unpack(payload)
    index = -1 if sid==-1 else meta["ids"].index(sid)
    return {name:means(values.tolist()) for name,values in zip(LABELS,data[:,index],strict=True)}
