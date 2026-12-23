"""G06. A release header and all its points become visible in a single InnoDB commit."""
from contextlib import closing
import json
import os

import pymysql
from M09.common import digest,encoded
from M17 import state
from lambda2.p2.schema import SOCKET,connect
from .common import DATABASE,require,previous,owner
from .clock import grid
from . import wire,model


def setup():
    with pymysql.connect(unix_socket=SOCKET,user="root",autocommit=True) as db,db.cursor() as c:
        c.execute("SELECT @@port")
        require(c.fetchone()==(13306,),"Not the clone MySQL service")
        c.execute(f"CREATE DATABASE IF NOT EXISTS {DATABASE} CHARACTER SET ascii COLLATE ascii_bin")
        c.execute("USE "+DATABASE)
        c.execute("""CREATE TABLE IF NOT EXISTS releases(
            id CHAR(64) PRIMARY KEY, stream VARCHAR(96) NOT NULL, origin VARCHAR(40) NOT NULL,
            w2_end VARCHAR(40) NOT NULL, clean_as_of VARCHAR(40) NOT NULL, identity_json LONGTEXT NOT NULL,
            rows_expected INT NOT NULL, published_utc DATETIME(6) NOT NULL,
            INDEX(stream,origin,published_utc)) ENGINE=InnoDB""")
        c.execute("""CREATE TABLE IF NOT EXISTS points(
            id CHAR(64),sid INT,horizon INT,target VARCHAR(40) NOT NULL,flow DOUBLE NOT NULL,occ DOUBLE NOT NULL,
            PRIMARY KEY(id,horizon,sid),INDEX(id,sid,horizon),FOREIGN KEY(id) REFERENCES releases(id))
            ENGINE=InnoDB""")
        for table in ("points","releases"):
            c.execute(f"GRANT SELECT,INSERT ON {DATABASE}.{table} TO 'gomo_v2_import'@'localhost'")
            c.execute(f"GRANT SELECT ON {DATABASE}.{table} TO 'gomo_v2_api'@'localhost'")
        c.execute(f"GRANT UPDATE(published_utc) ON {DATABASE}.releases TO 'gomo_v2_import'@'localhost'")
        c.execute("SELECT COUNT(*) FROM information_schema.tables WHERE TABLE_SCHEMA=%s AND ENGINE='InnoDB'",(DATABASE,))
        require(c.fetchone()==(2,),"Transactional storage required")


def rows(table,times):
    columns = [table[name].to_pylist() for name in
               ("sensor_id","horizon_min","pred_traffic_intensity","pred_sensor_occupancy")]
    return sorted([(sid,h,times["targets"][h//15-1],a,b) for sid,h,a,b in zip(*columns,strict=True)],
                  key=lambda r:(r[1],r[0]))


def visible(fid,identity=None,expected=None):
    with connect("read") as db,db.cursor() as c:
        c.execute("USE "+DATABASE)
        c.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        c.execute("SELECT identity_json,rows_expected,published_utc,origin,w2_end FROM releases WHERE id=%s",(fid,))
        release = c.fetchone()
        if not release:
            c.execute("SELECT 1 FROM points WHERE id=%s LIMIT 1",(fid,))
            require(not c.fetchone(),"Orphan rows")
            return None
        doc = json.loads(release[0])
        times = grid(doc)
        require(digest(encoded(doc))==fid and release[1]==53268 and
                release[3:]==(times["origin"],times["w2_end"]),"Release metadata mismatch")
        if identity is not None:
            require(identity==doc,"Identity mismatch")
        c.execute("SELECT sid,horizon,target,flow,occ FROM points WHERE id=%s ORDER BY horizon,sid",(fid,))
        values = c.fetchall()
        require(len(values)==release[1] and (expected is None or list(values)==expected),"Partial or divergent release")
        return release[2].isoformat()+"+00:00"


def publish(fault=None):
    fid = previous("01-resume")["forecast_id"]
    with owner("G06"),closing(wire.connect("G06")) as db:
        manifest,table = model.assemble(db,"G06",fid,model.load())
        ident = manifest["identity"]
        times = grid(ident)
        data = rows(table,times)
        seen = visible(fid,ident,data)
        if not seen:
            with connect("load") as con,con.cursor() as c:
                c.execute("USE "+DATABASE)
                con.begin()
                c.execute("INSERT INTO releases VALUES(%s,%s,%s,%s,%s,%s,%s,UTC_TIMESTAMP(6))",
                          (fid,ident["stream_id"],times["origin"],times["w2_end"],ident["clean_as_of"],
                           encoded(ident).decode(),len(data)))
                for i in range(0,len(data),1500):
                    c.executemany("INSERT INTO points VALUES(%s,%s,%s,%s,%s,%s)",[(fid,*r) for r in data[i:i+1500]])
                c.execute("SELECT sid,horizon,target,flow,occ FROM points WHERE id=%s ORDER BY horizon,sid",(fid,))
                require(list(c.fetchall())==data and visible(fid) is None,"Partial or divergent transaction")
                c.execute("UPDATE releases SET published_utc=UTC_TIMESTAMP(6) WHERE id=%s",(fid,))
                if fault=="before":
                    os._exit(93)
                con.commit()
                if fault=="after":
                    os._exit(94)
        when = visible(fid,ident,data)
        require(when,"Missing SQL release")
        with db:
            db.execute("UPDATE m16_release SET done=1 WHERE branch='G06' AND id=?",(fid,))
            db.execute("UPDATE m17_sink SET stream=?,stamp=?,finished=? WHERE branch='G06' AND id=?",
                       (ident["stream_id"],state.millis(times["origin"])//1000,state.millis(when),fid))
            db.execute("""INSERT OR IGNORE INTO p4_status
                SELECT id,'serving',started,finished,? FROM m17_sink WHERE branch='G06' AND id=?""",(when,fid))
        return when
