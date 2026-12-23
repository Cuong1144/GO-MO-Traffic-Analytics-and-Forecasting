"""Durable jobs for a single stream, version and generation per input manifest."""
from ..limits import require


def schedule(db,key,periods):
    require(len(set(periods))==len(periods)>0 and key[2]>=1,"Bad schedule")
    with db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("""CREATE TABLE IF NOT EXISTS jobs(stream,version,generation,period,state,
            attempts INTEGER,sha,mtime,PRIMARY KEY(stream,version,generation,period))""")
        inserted = 0
        for period in periods:
            inserted += db.execute("INSERT OR IGNORE INTO jobs VALUES(?,?,?,?,'pending',0,NULL,NULL)",
                                   (*key,period)).rowcount
        return inserted


def claim(db,key):
    with db:
        return db.execute("""UPDATE jobs SET state='running',attempts=attempts+1
            WHERE stream=? AND version=? AND generation=? AND state!='done'""",key).rowcount


def confirm(db,key,period,sha,mtime):
    with db:
        row = db.execute("SELECT state,sha,mtime FROM jobs WHERE stream=? AND version=? AND generation=? AND period=?",
                         (*key,period)).fetchone()
        require(row and (row[0]=="running" or tuple(row)==("done",sha,mtime)),"Unexpected or changed publication")
        return db.execute("""UPDATE jobs SET state='done',sha=?,mtime=? WHERE stream=? AND version=?
            AND generation=? AND period=? AND state='running'""",(sha,mtime,*key,period)).rowcount


def jobs(db,key):
    return [dict(period=k,state=s,attempts=n,sha=sha,mtime=mt) for k,s,n,sha,mt in db.execute(
            "SELECT period,state,attempts,sha,mtime FROM jobs WHERE stream=? AND version=? AND generation=? ORDER BY period",key)]
