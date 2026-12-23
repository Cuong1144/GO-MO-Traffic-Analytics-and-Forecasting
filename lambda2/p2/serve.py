"""M11 shadow API. Static page and calculations come from the pinned M11 release."""
from contextlib import closing, ExitStack
from http.server import ThreadingHTTPServer
import json
import os
import pwd
import re
import sqlite3
import sys
import time
from urllib.parse import parse_qs, urlsplit

import pymysql
from M11 import comparison, realtime, store
from .common import STATE, guard, previous, require
from .schema import connect

PORT = 18767
SERVE = STATE.parent/"p2-api"
CONFIG = SERVE/"readers.json"
FEATURES = ("observed","forecast","comparisons")


class Row(tuple):
    """The two access patterns M11 expects from sqlite3.Row."""
    def __new__(cls,fields,values):
        row = super().__new__(cls,values)
        row.fields = fields
        return row

    def keys(self):
        return self.fields

    def __getitem__(self,key):
        return super().__getitem__(self.fields.index(key) if isinstance(key,str) else key)


class Result(list):
    def fetchone(self):
        return self[0] if self else None


class Reader:
    def __init__(self,db):
        self.db = db

    def execute(self,sql,values=()):
        # Only read statements supplied by the frozen M11 calculations, never user-provided SQL.
        require(sql.lstrip().upper().startswith("SELECT "),"Read-only")
        sql = sql.replace("json_extract(summary,'$.stream_id')","JSON_UNQUOTE(JSON_EXTRACT(summary,'$.stream_id'))")
        sql = sql.replace("r.rowid","r.sequence_no").replace("?","%s")
        with self.db.cursor() as c:
            c.execute(sql,values)
            fields = [k[0] for k in c.description]
            return Result(Row(fields,r) for r in c.fetchall())


def routes(names):
    require(len(names)==3 and set(names)<={"mysql","sqlite"},"Choose a reader per feature")
    tmp = CONFIG.with_suffix(".new")
    tmp.write_text(json.dumps(dict(zip(FEATURES,names))))
    tmp.chmod(0o644)
    tmp.replace(CONFIG)


def render(cfg,reference,password,gen,stream=None,sensor=None,forecast_sensor=None,forecast_id=None,forecast_stream=None,
           *,mysql_reader=None):
    require(set(cfg)==set(FEATURES) and set(cfg.values())<={"mysql","sqlite"},"Invalid reader config")
    with ExitStack() as stack:
        handles = {}
        if "sqlite" in cfg.values():
            db = stack.enter_context(closing(sqlite3.connect(reference.as_uri()+"?immutable=1&mode=ro",uri=True)))
            db.row_factory=sqlite3.Row
            db.execute("BEGIN")
            handles["sqlite"] = db
        if mysql_reader is not None:
            # P6 supplies a reader already scoped to one consistent MySQL snapshot.
            require(set(cfg.values())=={"mysql"},"External reader needs all MySQL routes")
            handles["mysql"] = mysql_reader
        elif "mysql" in cfg.values():
            sql = stack.enter_context(connect("read",password))
            with sql.cursor() as c:
                c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                c.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
                c.execute("SELECT gen FROM publication WHERE slot=1")
                actual = c.fetchone()
                if not actual or ("sqlite" in cfg.values() and actual[0]!=gen):
                    raise sqlite3.OperationalError("Incompatible reader versions")
            handles["mysql"] = Reader(sql)
        obs,fc,cmp = (handles[cfg[k]] for k in FEATURES)
        data = store.observed(obs,stream,sensor)
        if data.get("stream"):
            data["selected_source"] = store.selected(obs,data["stream"])
        if data.get("revision",0)<0:
            data["revision"] = obs.execute("SELECT count(*) FROM minute_batch WHERE stream=?",(data["stream"],)).fetchone()[0]
        pending = fc.execute("""SELECT r.id,total,received,manifest,s.stream AS stream_id FROM m16_release r
            LEFT JOIN forecast_stream s ON s.id=r.id LEFT JOIN stream_source c ON c.stream=s.stream
            WHERE branch='G06' AND done=0 AND COALESCE(c.source,'auto')!='hdfs'
            AND (? IS NULL OR s.stream=?) AND NOT EXISTS
            (SELECT 1 FROM forecast_release f WHERE f.id=r.id) ORDER BY r.rowid DESC LIMIT 20""",
            (forecast_stream,forecast_stream))
        return dict(observed=data,forecast=store.forecast(fc,forecast_sensor,forecast_id,forecast_stream),
                    w3=[json.loads(r[0]) for r in fc.execute(
                        "SELECT summary FROM w3_progress WHERE ? IS NULL OR stream=? ORDER BY stream",
                        (forecast_stream,forecast_stream))],
                    comparisons=comparison.comparisons(cmp,data.get("stream")),
                    forecast_pending=[dict(r) for r in pending])


def handler(reference,password,gen,*,renderer=render):
    class Api(realtime.handler(reference)):
        def do_GET(self):
            route = urlsplit(self.path)
            if route.path!="/api/status":
                return super().do_GET()
            q = parse_qs(route.query)
            def arg(name):
                return q.get(name,[None])[0]
            def number(name):
                val = arg(name)
                if val is None:
                    return None
                if not re.fullmatch("[0-9]{1,10}",val) or int(val)>realtime.MAX_SENSOR_ID:
                    raise ValueError("ID cảm biến phải là số nguyên không âm trong phạm vi INT")
                return int(val)
            try:
                fid=arg("forecast_id")
                if fid and not re.fullmatch("[a-f0-9]{64}",fid):
                    raise ValueError("Mã lượt dự báo phải là SHA-256")
                arguments = (arg("stream"),number("sensor"),number("forecast_sensor"),fid,arg("forecast_stream"))
            except ValueError as exc:
                return self.response_json({"error":str(exc)},400)
            try:
                cfg = json.loads(CONFIG.read_bytes())
                data = renderer(cfg,reference,password,gen,*arguments)
            except (pymysql.MySQLError,sqlite3.Error,OSError,ValueError) as exc:
                print("Reader error",type(exc).__name__,str(exc)[:180],file=sys.stderr)
                return self.response_json({"error":"Chưa đọc được thống kê. Sẽ tự thử lại."},503)
            data["raw_preview"]=None
            for key,name in [("monitor","m17/status.json"),("raw_preview","m13/preview.json")]:
                try:
                    doc = json.loads((STATE.parent/name).read_bytes())
                    if key=="monitor":
                        doc["stale"]=time.time()*1000-doc["at_ms"]>max(30000,3*doc["interval_ms"])
                    elif doc["event"]["schema_version"]!=1 or doc["event"]["interval_min"] not in (1,15):
                        continue
                    data[key]=doc
                except (OSError,ValueError,KeyError,TypeError):
                    continue
            self.response_json(data)
    return Api


def start():
    guard()
    source = previous("04-sync")
    SERVE.mkdir(mode=0o755,exist_ok=True)
    SERVE.chmod(0o755)
    path = STATE/source["reference"]
    require(path.parent==STATE and path.is_file() and not path.is_symlink(),"Invalid reference")
    dest = SERVE/path.name
    if not dest.exists():
        from .history import copy_db
        copy_db(path,dest)
    user = pwd.getpwnam("gomo")
    os.chown(dest,0,user.pw_gid)
    dest.chmod(0o440)
    password=(STATE/"read.secret").read_text()
    routes(["mysql"]*3)
    os.setgroups([])
    os.setgid(user.pw_gid)
    os.setuid(user.pw_uid)
    with ThreadingHTTPServer(("127.0.0.1",PORT),handler(dest,password,source["generation"])) as server:
        print("M11 V2",PORT,source["generation"])
        server.serve_forever()


if __name__=="__main__":
    if sys.argv[1:]:
        guard()
        routes(sys.argv[1:])
    else:
        start()
