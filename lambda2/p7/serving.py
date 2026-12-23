"""A private MySQL publication with a read-only API role and a distinct SQLite fallback."""
from contextlib import closing
import json
import secrets
import time
import numpy as np
import pymysql

from M11 import store
from M13.events import encode
from M14.windows import timestamp
from lambda2.p2 import schema
from lambda2.p3 import ring
from .common import STATE,NAME,STREAM,START,ROWS,V1,V2,require,digest,encoded,safety,event

ROLES = {"read":NAME+"_api","write":NAME+"_writer"}
FC = ("forecast_stream","forecast_point","forecast_horizon","forecast_release")


def setup():
    with pymysql.connect(unix_socket=schema.SOCKET,user="root",autocommit=True) as db,db.cursor() as c:
        c.execute("SELECT @@port")
        require(c.fetchone()==(13306,),"Wrong MySQL")
        c.execute("SELECT User FROM mysql.user WHERE User IN (%s,%s)",tuple(ROLES.values()))
        require(not c.fetchall(),"Existing role")
        c.execute(f"CREATE DATABASE {NAME} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        c.execute("USE "+NAME)
        c.execute("CREATE TABLE publication(slot INT PRIMARY KEY,gen BIGINT NOT NULL) ENGINE=InnoDB")
        c.execute("INSERT INTO publication VALUES(1,0)")
        for table,(_,keys,index) in schema.TABLES.items():
            fields = ",".join(f"`{k}` {schema.datatype(table,k)}" for k in schema.columns(table))
            suffix = ","+index.replace("gen,","") if index else ""
            c.execute(f"CREATE TABLE {table}({fields},PRIMARY KEY({schema.quoted(keys.split())}){suffix}) ENGINE=InnoDB")
        for role,user in ROLES.items():
            secret = secrets.token_urlsafe(32)
            with (STATE/(role+".secret")).open("x") as f:
                f.write(secret)
            c.execute("CREATE USER %s@'localhost' IDENTIFIED BY %s WITH MAX_USER_CONNECTIONS 3",(user,secret))
            rights = "SELECT" if role=="read" else "SELECT,INSERT"
            c.execute(f"GRANT {rights} ON {NAME}.* TO %s@'localhost'",(user,))
            if role=="write":
                for table in ("observed_total","publication"):
                    c.execute(f"GRANT UPDATE ON {NAME}.{table} TO %s@'localhost'",(user,))


def connect(role):
    return pymysql.connect(unix_socket=schema.SOCKET,user=ROLES[role],database=NAME,
        password=(STATE/(role+".secret")).read_text(),autocommit=True,connect_timeout=4,
        read_timeout=30,write_timeout=30,init_command="SET SESSION innodb_lock_wait_timeout=4")


def insert(c,table,rows):
    fields = schema.columns(table)
    sql = f"INSERT INTO {table} VALUES ("+",".join(["%s"]*len(fields))+")"
    if table=="observed_total":
        sql+=" ON DUPLICATE KEY UPDATE "+",".join(f"{f}=VALUES({f})" for f in fields[3:])
    for i in range(0,len(rows),1000):
        c.executemany(sql,rows[i:i+1000])


def commit(sql,batches,check):
    sql.begin()
    try:
        with sql.cursor() as c:
            c.execute("SELECT gen FROM publication WHERE slot=1 FOR UPDATE")
            generation = c.fetchone()[0]
            for table,rows in batches:
                insert(c,table,rows)
            check(c)
            c.execute("UPDATE publication SET gen=gen+1 WHERE slot=1 AND gen=%s",(generation,))
            require(c.rowcount==1,"Stale SQL writer")
        sql.commit()
    except BaseException:
        sql.rollback()
        raise


def publish_forecast(sql,db,fid):
    data = []
    for table in FC:
        fields = schema.quoted(schema.columns(table))
        order = schema.quoted(schema.TABLES[table][1].split())
        values = list(map(tuple,db.execute(f"SELECT {fields} FROM {table} WHERE id=? ORDER BY {order}",(fid,))))
        data.append((table,values))
    require([len(rows) for _,rows in data]==[1,53268,12,1],"Incomplete release")
    def check(c):
        for table,rows in data:
            order = schema.quoted(schema.TABLES[table][1].split())
            c.execute(f"SELECT * FROM {table} WHERE id=%s ORDER BY {order}",(fid,))
            require(list(c.fetchall())==rows,"MySQL release mismatch")
    commit(sql,data,check)


def advance(src,legacy,shadow,sql,i,window):
    begin = time.monotonic()
    row = ROWS[i]
    t = START+i
    stamp = timestamp(t).isoformat()
    data = src.execute("SELECT version,body FROM outbox WHERE stream=? AND t=?",(STREAM,t)).fetchone()
    require(digest(data[1])==data[0],"W1 digest")
    meta,frames = ring.unpack(data[1])
    require(meta["t"]==t and meta["offsets"]==row["positions"] and meta["stream"]==STREAM,"W1 cursor")
    original = list(map(tuple,src.execute("SELECT sid,flow,occupancy,speed FROM observation "
                        "WHERE stream=? AND event=? ORDER BY sid",(STREAM,stamp))))
    projected = [(sid,*[int(r[j]) if r[j+1] else None for j in (1,3,5)])
                 for sid,r in zip(meta["ids"],frames[0,:-1],strict=True)]
    require(len(original)==4439 and original==projected and digest(encode(original))==row["sha"],"Sensor drift")
    window.append(frames[0].copy())
    for j,size in enumerate(ring.SIZES):
        require(np.array_equal(frames[j+1],np.sum(list(window)[-size:],axis=0)),"Window drift")
    summary = json.loads(src.execute("SELECT summary FROM minute_batch WHERE stream=? AND event=?",
                                     (STREAM,stamp)).fetchone()[0])
    for db,values in ((legacy,original),(shadow,projected)):
        require(store.apply_minute(db,summary,values)==i+1,"Revision drift")
    totals = "SELECT * FROM observed_total WHERE stream=? AND day=? ORDER BY sid"
    args = STREAM,meta["day"]
    daily = list(map(tuple,legacy.execute(totals,args)))
    require(daily==list(map(tuple,shadow.execute(totals,args))) and len(daily)==4440 and
            np.array_equal(np.asarray([x[3:] for x in daily[1:]+daily[:1]]),frames[-1]),"Daily drift")
    batch = tuple(shadow.execute("SELECT * FROM minute_batch WHERE revision=?",(i+1,)).fetchone())
    obs = [(STREAM,stamp,*r) for r in projected]
    def check(c):
        c.execute("SELECT * FROM observation WHERE stream=%s AND event=%s ORDER BY sid",(STREAM,stamp))
        require(list(c.fetchall())==obs,"Observation readback")
        c.execute(totals.replace("?","%s"),args)
        require(list(c.fetchall())==daily,"Total readback")
        c.execute("SELECT * FROM minute_batch WHERE revision=%s",(i+1,))
        require(c.fetchone()==batch,"Latest version mismatch")
    commit(sql,[("observation",obs),("minute_batch",[batch]),("observed_total",daily)],check)
    elapsed = time.monotonic()-begin
    event("w1",i=i,t=t,version=data[0],sha=row["sha"],daily=digest(encoded(daily)),keys=4439,
          positions=row["positions"],seconds=elapsed)
    return elapsed


def restore_window(src,n):
    from collections import deque
    window = deque(maxlen=60)
    for (body,) in src.execute("SELECT body FROM outbox WHERE t>=? AND t<? ORDER BY t",(START+n-60,START+n)):
        window.append(ring.unpack(body)[1][0].copy())
    require(len(window)==min(n,60),"Missing history")
    return window
