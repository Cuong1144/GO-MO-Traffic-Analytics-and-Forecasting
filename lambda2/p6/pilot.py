"""Optional, bounded read-ahead for one P6 stream in one immutable MySQL generation."""
from datetime import datetime, timedelta
from hashlib import sha256
from itertools import groupby
import marshal

import pymysql
from lambda2.p2 import serve
from lambda2.p2.common import OLD, require

SAMPLES = "sid,flow,occupancy,speed,event"
POINTS = "horizon,target,flow,occupancy"
TOTALS = serve.store.TOTAL_COLUMNS
RECENT = f"SELECT {SAMPLES} FROM observation WHERE stream=? AND sid=? AND event BETWEEN ? AND ? ORDER BY event"
LATEST = f"SELECT {SAMPLES} FROM observation WHERE stream=? AND sid=? ORDER BY event DESC LIMIT 1"
DAILY = f"SELECT {TOTALS} FROM observed_total WHERE stream=? AND day=? AND sid=?"
FORECAST = f"SELECT {POINTS} FROM forecast_point WHERE id=? AND sid=? ORDER BY horizon"


class Pilot:
    def __init__(self,db,stream,fid,day,end,*,mysql):
        start = (datetime.fromisoformat(end)-timedelta(minutes=59)).isoformat()
        self.index = {}
        self.checks = {}
        self.size = 0
        self.hits = 0
        def load(label,sql,args,limit):
            h = sha256()
            n = 0
            if mysql:
                cur = db.cursor(pymysql.cursors.SSCursor)
                cur.execute(sql.replace("?","%s"),args)
            else:
                cur = db.execute(sql,args)
            try:
                for sid,group in groupby(cur,lambda r:r[0]):
                    rows = []
                    for row in group:
                        item = tuple(row)
                        require(len(rows)<limit,"Unexpected pilot width")
                        h.update(repr(item).encode()+b"\n")
                        rows.append(item)
                        n += 1
                    yield sid,rows
            finally:
                cur.close()
            self.checks[label] = dict(n=n,sha256=h.hexdigest())

        def put(sql,args,fields,rows):
            # marshal is confined to bytes created in this process. No deserialization of external data.
            payload = marshal.dumps(rows)
            self.size += len(payload)
            require(self.size<=32*1024**2 and len(self.index)<20000,"Read-ahead limit")
            self.index[sql,args] = fields.split(","),payload

        for sid,rows in load("recent",f"SELECT {SAMPLES} FROM observation WHERE stream=? "
                             "AND event BETWEEN ? AND ? ORDER BY sid,event",(stream,start,end),60):
            put(RECENT,(stream,sid,start,end),SAMPLES,rows)
            if rows[-1][-1]==end:
                put(LATEST,(stream,sid),SAMPLES,rows[-1:])
        for sid,rows in load("daily",f"SELECT sid,{TOTALS} FROM observed_total "
                             "WHERE stream=? AND day=? AND sid>=0 ORDER BY sid",(stream,day),1):
            put(DAILY,(stream,day,sid),TOTALS,[rows[0][1:]])
        for sid,rows in load("points",f"SELECT sid,{POINTS} FROM forecast_point "
                             "WHERE id=? ORDER BY sid,horizon",(fid,),12):
            put(FORECAST,(fid,sid),POINTS,[r[1:] for r in rows])
        self.checks.update(stream=stream,fid=fid,day=day,end=end)

    def get(self,sql,args):
        entry = self.index.get((" ".join(sql.split()),tuple(args)))
        if entry is not None:
            fields,payload = entry
            self.hits += 1
            return serve.Result(serve.Row(fields,row) for row in marshal.loads(payload))

    @classmethod
    def preload(cls,db,gen):
        with db.cursor() as c:
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            c.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            c.execute("SELECT gen FROM publication WHERE slot=1")
            require(c.fetchone()==(gen,),"Pilot publication changed")
            c.execute("SELECT day,event FROM minute_batch WHERE stream=%s ORDER BY event DESC LIMIT 1",(OLD,))
            day,end = c.fetchone()
            c.execute("SELECT id FROM forecast_alias WHERE stream=%s",(OLD,))
            (fid,), = c.fetchall()
        result = cls(db,OLD,fid,day,end,mysql=True)
        db.rollback()
        return result
