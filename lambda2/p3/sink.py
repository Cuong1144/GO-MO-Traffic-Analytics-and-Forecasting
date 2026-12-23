"""P3 shadow-only MySQL publication. Never update publication or P2 generation tables."""
from hashlib import sha256
import pymysql
from lambda2.p2.schema import NAME, SOCKET, connect
from .common import RUN, require

CHUNK = 32768


def setup():
    with pymysql.connect(unix_socket=SOCKET,user="root",database=NAME,autocommit=True) as db,db.cursor() as c:
        c.execute("SELECT @@port")
        require(c.fetchone()==(13306,),"Wrong MySQL")
        c.execute("CREATE DATABASE IF NOT EXISTS gomo_p3 CHARACTER SET ascii COLLATE ascii_bin")
        c.execute("USE gomo_p3")
        c.execute("""CREATE TABLE IF NOT EXISTS p3_part(
            trial VARCHAR(16),stream VARCHAR(96),t BIGINT,version CHAR(64),part INT,body MEDIUMBLOB NOT NULL,
            PRIMARY KEY(trial,stream,t,version,part)) ENGINE=InnoDB""")
        c.execute("""CREATE TABLE IF NOT EXISTS p3_release(
            trial VARCHAR(16),stream VARCHAR(96),t BIGINT,version CHAR(64),parts INT NOT NULL,
            released TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6),PRIMARY KEY(trial,stream,t)) ENGINE=InnoDB""")
        c.execute("""CREATE OR REPLACE VIEW p3_w1 AS SELECT p.*,r.parts,r.released
            FROM p3_part p JOIN p3_release r USING(trial,stream,t,version)""")
        c.execute("GRANT SELECT ON gomo_p3.p3_w1 TO 'gomo_v2_api'@'localhost'")
        for table in ("p3_part","p3_release"):
            c.execute(f"GRANT SELECT,INSERT ON gomo_p3.{table} TO 'gomo_v2_import'@'localhost'")


def publish(con,stream,t,version,payload,interrupt=False):
    require(sha256(payload).hexdigest()==version,"Bad outbox digest")
    key = RUN,stream,t,version
    chunks = [payload[i:i+CHUNK] for i in range(0,len(payload),CHUNK)]
    with con.cursor() as c:
        c.execute("USE gomo_p3")
        c.execute("SELECT version FROM p3_release WHERE trial=%s AND stream=%s AND t=%s",key[:3])
        current = c.fetchone()
        if current:
            require(current[0]==version,"Conflicting publication")
            return False
        c.executemany("INSERT IGNORE INTO p3_part VALUES(%s,%s,%s,%s,%s,%s)",
                      [(*key,i,x) for i,x in enumerate(chunks[:1] if interrupt else chunks)])
        if interrupt:
            return False
        con.begin()
        try:
            c.execute("""SELECT part,body FROM p3_part WHERE trial=%s AND stream=%s AND t=%s AND version=%s
                ORDER BY part FOR SHARE""",key)
            require(list(c.fetchall())==list(enumerate(chunks)),"Incomplete W1")
            c.execute("INSERT INTO p3_release(trial,stream,t,version,parts) VALUES(%s,%s,%s,%s,%s)",
                      (*key,len(chunks)))
            con.commit()
        except BaseException:
            con.rollback()
            raise
    return True


def read(con,stream,t):
    with con.cursor() as c:
        c.execute("USE gomo_p3")
        c.execute("SELECT part,body,version,parts FROM p3_w1 WHERE trial=%s AND stream=%s AND t=%s ORDER BY part",
                  (RUN,stream,t))
        rows = c.fetchall()
        if not rows:
            return None
        data = b"".join(r[1] for r in rows)
        require([r[0] for r in rows]==list(range(rows[0][3])) and sha256(data).hexdigest()==rows[0][2],
                "Invalid serving data")
        return data


def drain(db,stream,probe=False):
    with connect("load") as wr,connect("read") as rd:
        count = 0
        for t,v,body,done in db.execute("SELECT t,version,body,delivered FROM outbox WHERE stream=? ORDER BY t",
                                        (stream,)):
            if not done:
                if probe and count==0 and read(rd,stream,t) is None:
                    require(len(body)>CHUNK,"Need a multipart W1")
                    publish(wr,stream,t,v,body,True)
                    require(read(rd,stream,t) is None,"Partial W1 visible")
                publish(wr,stream,t,v,body)
                require(not publish(wr,stream,t,v,body),"Duplicate W1")
            require(read(rd,stream,t)==body,"MySQL readback")
            if not done:
                with db:
                    db.execute("UPDATE outbox SET delivered=1 WHERE stream=? AND t=? AND version=?",(stream,t,v))
            count+=1
    return count
