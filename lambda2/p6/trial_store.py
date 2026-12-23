"""Private append-only MySQL publication for the advancing replay, never the P2 pointer."""
from contextlib import closing
import json
import secrets
import time

import pymysql
from M11 import store
from lambda2.p2 import schema,sync
from .common import RUN,OUT,STATE,STREAM,base,p4,require,passed,previous
from .switch import send_minute,transfer,cut

require(RUN.startswith("p6d") and len(RUN)<=9,"Dedicated rehearsal required")
NAME = "gomo_trial_"+RUN
ROLES = {"read":(NAME+"_api",3),"load":(NAME+"_writer",1)}
HISTORY = ("observation","minute_batch","forecast_stream","forecast_release","forecast_point","forecast_horizon")
rows = [json.loads(line) for line in (OUT.parent/"p6/fast.jsonl").read_bytes().splitlines()]
old,new = json.loads((OUT.parent/"p6/02-routing.json").read_bytes())["ids"]
require(len(rows)==180 and rows[-1]["fid"]==new and old!=new,"Bad input")

def select_trial():
    # This module runs only in fresh P6d processes. No routes or secrets shared with P2.
    schema.NAME,schema.ROLES,schema.STATE = NAME,ROLES,STATE


def setup():
    with pymysql.connect(unix_socket=schema.SOCKET,user="root",autocommit=True) as db,db.cursor() as c:
        c.execute("SELECT @@port")
        require(c.fetchone()==(13306,),"Unexpected server")
        c.execute("SELECT User FROM mysql.user WHERE User IN (%s,%s)",tuple(x[0] for x in ROLES.values()))
        require(not c.fetchall(),"Foreign role")
        c.execute(f"CREATE DATABASE {NAME} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        c.execute("USE "+NAME)
        for table in ["generations","publication"]+["d_"+t for t in schema.TABLES]:
            c.execute(f"CREATE TABLE {table} LIKE gomo_serving_v2.{table}")
        if RUN!="p6d":
            # This drill accumulates generations. Put equality predicates first on cold lookup.
            c.execute("CREATE INDEX by_sensor_time ON d_observation(stream,sid,event,gen)")
            c.execute("CREATE INDEX by_forecast_sensor ON d_forecast_point(id,sid,horizon,gen)")
            c.execute("CREATE INDEX by_stream_time ON d_minute_batch(stream,event,gen)")
        for table in schema.TABLES:
            op = "<=" if table in HISTORY else "="
            fields = schema.quoted(schema.columns(table))
            c.execute(f"CREATE VIEW {table} AS SELECT {fields} FROM d_{table} d "
                      f"JOIN publication p ON d.gen{op}p.gen WHERE p.slot=1")
        for role,(user,limit) in ROLES.items():
            secret = secrets.token_urlsafe(32)
            with (STATE/(role+".secret")).open("x") as f:
                f.write(secret)
            c.execute("CREATE USER %s@'localhost' IDENTIFIED BY %s WITH MAX_USER_CONNECTIONS %s",
                      (user,secret,limit))
            if role=="read":
                for table in (*schema.TABLES,"publication"):
                    c.execute(f"GRANT SELECT ON {NAME}.{table} TO %s@'localhost'",(user,))
            else:
                c.execute(f"GRANT SELECT,INSERT ON {NAME}.* TO %s@'localhost'",(user,))
                for table in ("publication","generations"):
                    c.execute(f"GRANT UPDATE ON {NAME}.{table} TO %s@'localhost'",(user,))


def publish(db,prior,n,fid=None):
    # This fixture has no corrections. Refuse a repeated key in ANY preceding generation.
    require((prior==0 and n==176 and fid==old) or
            (1<=prior<=4 and n==176+prior and (fid==new if n==180 else fid is None)),"Invalid cut")
    version = cut(db,rows)
    require(version["minutes"]==n,"Unexpected local head")
    with schema.connect("load") as writer,writer.cursor() as c:
        require(sync.active(c)==prior,"Publication changed")
        c.execute("INSERT INTO generations(cut,stage) VALUES(%s,'loading')",(json.dumps(version),))
        gen = c.lastrowid
        require(gen==prior+1,"Generation gap")
        counts = {}
        for table in (*HISTORY,"observed_total"):
            cols = schema.columns(table)
            fields = schema.quoted(cols)
            order = schema.quoted(schema.TABLES[table][1].split())
            condition,args = "",()
            if table.startswith("forecast"):
                if not fid:
                    continue
                condition,args = " WHERE id=?",(fid,)
            elif prior and table!="observed_total":
                condition,args = " WHERE event=?",(db.execute("SELECT MAX(event) FROM minute_batch").fetchone()[0],)
            sql = f"SELECT {fields} FROM {table}"+condition+f" ORDER BY {order}"
            src = db.execute(sql,args)
            insert = f"INSERT INTO d_{table} VALUES ("+",".join(["%s"]*(len(cols)+1))+")"
            count = 0
            while chunk := src.fetchmany(1400):
                c.executemany(insert,[(gen,*r) for r in chunk])
                count += len(chunk)
                time.sleep(.012)
            counts[table] = count
            if prior and table in HISTORY:
                key = "event" if table in ("minute_batch","observation") else "id"
                c.execute(f"SELECT 1 FROM d_{table} WHERE gen<%s AND {key}=%s LIMIT 1",(gen,args[0]))
                require(c.fetchone() is None,"Duplicate "+table)
            with writer.cursor(pymysql.cursors.SSCursor) as check:
                check.execute(f"SELECT {fields} FROM d_{table} WHERE gen=%s ORDER BY {order}",(gen,))
                for left,right in zip(db.execute(sql,args),check,strict=True):
                    require(tuple(left)==right,"SQL drift "+table)
        require(counts["observation"]==(1 if prior else n)*4439 and counts["observed_total"]==4440
                and counts.get("forecast_point",0)==(53268 if fid else 0),"Incomplete publication")
        require(sync.active(c)==prior,"Premature visibility")
        c.execute("UPDATE generations SET stage='verified' WHERE gen=%s AND stage='loading'",(gen,))
        sync.promote(writer,gen,prior)
        require(sync.active(c)==gen,"Publication failed")
    passed("gen-"+str(gen),counts=counts,barrier=version)
    return version


def init():
    base.guard()
    select_trial()
    require(not (STATE/"v1.sqlite").exists(),"New run required")
    setup()
    with closing(base.ro(base.STATE.parent/"p6/fast.sqlite")) as source,closing(base.ro(p4.p3.REF)) as ref:
        for name in ("v1","v2"):
            path = STATE/(name+".sqlite")
            store.initialize(path)
            with closing(store.connect(path)) as db:
                db.execute("PRAGMA cache_size=-65536")
                db.execute("PRAGMA wal_autocheckpoint=8192")
                for i in range(176):
                    send_minute(source,db,i,name=="v2")
                transfer(db,ref,old)
                if name=="v1":
                    first = cut(db,rows)
                else:
                    require(first==cut(db,rows),"Initial mismatch")
                    publish(db,0,176,old)
    passed("init",database=NAME,minutes=176,ids=[old,new],keys=176*4439,indexed=RUN!="p6d")


if __name__=="__main__":
    init()
