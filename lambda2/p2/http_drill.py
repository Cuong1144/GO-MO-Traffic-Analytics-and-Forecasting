"""Fresh MySQL instance for a five-generation rehearsal with the actual PublishedReader."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import select
import shutil
import subprocess
import sys
import threading
import time
from unittest.mock import patch

import pymysql
from . import schema, serve
from .fast import PublishedReader
from lambda2.p6 import advance as a
from lambda2.p6.common import RUN, OUT, base, require, save, passed
from lambda2.p6.review import read
from lambda2.p6.accept import route
from lambda2.p6 import trial_store as trial, proxy

WORK = Path("/tmp/http-trial")
SOCKET = str(WORK/"mysql.sock")
LIVE = OUT.parent/"p6f"
P7 = OUT.parent/"p7e"
PORTS = (a.GATE,a.LEGACY,a.MYSQL)
ADMIN_PASSWORD = secrets.token_urlsafe(36)


def configure():
    require(re.fullmatch("p6dh[a-z0-9]{1,5}", RUN) and OUT.is_dir(), "Dedicated trial only")
    require(os.path.ismount("/tmp") and not Path("/run/mysqld/mysqld.sock").exists()
            and WORK.resolve()==WORK, "Use the private mount namespace")
    base.guard()
    trial.STATE = a.STATE = WORK/"stores"
    a.V1, a.V2 = a.STATE/"v1.sqlite", a.STATE/"v2.sqlite"
    trial.select_trial()
    schema.SOCKET = SOCKET
    proxy.STATE = a.STATE/"route"
    proxy.BACKENDS = dict(v1=(a.LEGACY,a.LEGACY), v2=(a.MYSQL,a.MYSQL))


@contextmanager
def gateway_log():
    # Buffer high-rate telemetry inside the tmpfs. Flush after all HTTP workers join.
    log = WORK/"rehearsal-http.jsonl"
    lock = threading.Lock()
    with log.open("x") as fp:
        def append(name,event):
            if name!="http":
                return a.append("rehearsal-"+name,event)
            with lock:
                print(json.dumps(dict(at=time.time(),**event)),file=fp)
        with patch.object(proxy,"append",append):
            yield
    with (OUT/log.name).open("xb") as dst:
        dst.write(log.read_bytes())


def admin(bootstrap=False):
    require(schema.SOCKET==SOCKET and schema.NAME==trial.NAME and Path(SOCKET).is_socket(), "Wrong socket")
    db = pymysql.connect(unix_socket=SOCKET, user="root", password="" if bootstrap else ADMIN_PASSWORD,
                         autocommit=True, connect_timeout=2)
    with db.cursor() as c:
        c.execute("SELECT @@datadir,@@socket,@@skip_networking")
        require(c.fetchone()==(str(WORK/"data")+"/",SOCKET,1), "Wrong database")
    return db


@contextmanager
def mysql():
    WORK.mkdir()
    shutil.chown(WORK,user="mysql",group="gomo")
    WORK.chmod(0o700)
    a.STATE.mkdir()
    args = ["/usr/sbin/mysqld","--no-defaults","--user=mysql","--skip-networking","--mysqlx=OFF",
            "--skip-log-bin","--socket="+SOCKET,"--pid-file="+str(WORK/"pid"),
            "--datadir="+str(WORK/"data"),"--innodb-buffer-pool-size=96M","--max-connections=8",
            "--secure-file-priv=NULL","--innodb-redo-log-capacity=48M"]
    subprocess.run(args+["--initialize-insecure"],check=True,timeout=100)
    with subprocess.Popen(args) as proc:
        try:
            end = time.monotonic()+60
            while not Path(SOCKET).is_socket():
                require(proc.poll() is None and time.monotonic()<end,"MySQL did not start")
                time.sleep(.2)
            with admin(bootstrap=True) as db, db.cursor() as c:
                c.execute("ALTER USER 'root'@'localhost' IDENTIFIED BY %s",(ADMIN_PASSWORD,))
            WORK.chmod(0o710)
            yield
        finally:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(timeout=30)


def setup():
    # Same append-only views as P6di, built entirely on the disposable server.
    with admin() as db, db.cursor() as c:
        c.execute(f"CREATE DATABASE {trial.NAME} CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
        c.execute("USE "+trial.NAME)
        c.execute("CREATE TABLE generations(gen BIGINT AUTO_INCREMENT PRIMARY KEY,cut LONGTEXT NOT NULL,"
                  "stage VARCHAR(20) NOT NULL) ENGINE=InnoDB")
        c.execute("CREATE TABLE publication(slot TINYINT PRIMARY KEY,gen BIGINT NOT NULL,"
                  "published TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6), FOREIGN KEY(gen) REFERENCES generations(gen))")
        for table,(_,keys,index) in schema.TABLES.items():
            columns = schema.columns(table)
            fields = ",".join(schema.quoted([k])+" "+schema.datatype(table,k) for k in columns)
            suffix = ","+index if index else ""
            c.execute(f"CREATE TABLE d_{table}(gen BIGINT NOT NULL,{fields},"
                      f"PRIMARY KEY(gen,{schema.quoted(keys.split())}){suffix},"
                      "FOREIGN KEY(gen) REFERENCES generations(gen)) ENGINE=InnoDB")
            op = "<=" if table in trial.HISTORY else "="
            c.execute(f"CREATE VIEW {table} AS SELECT {schema.quoted(columns)} FROM d_{table} d "
                      f"JOIN publication p ON d.gen{op}p.gen WHERE p.slot=1")
        c.execute("CREATE INDEX by_sensor_time ON d_observation(stream,sid,event,gen)")
        c.execute("CREATE INDEX by_forecast_sensor ON d_forecast_point(id,sid,horizon,gen)")
        c.execute("CREATE INDEX by_stream_time ON d_minute_batch(stream,event,gen)")
        for role,(user,limit) in trial.ROLES.items():
            password = secrets.token_urlsafe(32)
            (a.STATE/(role+".secret")).write_text(password)
            c.execute("CREATE USER %s@'localhost' IDENTIFIED BY %s WITH MAX_USER_CONNECTIONS %s",
                      (user,password,limit))
            if role=="read":
                for table in (*schema.TABLES,"publication"):
                    c.execute(f"GRANT SELECT ON {trial.NAME}.{table} TO %s@'localhost'",(user,))
            else:
                c.execute(f"GRANT SELECT,INSERT ON {trial.NAME}.* TO %s@'localhost'",(user,))
                for table in ("generations","publication"):
                    c.execute(f"GRANT UPDATE ON {trial.NAME}.{table} TO %s@'localhost'",(user,))


@contextmanager
def candidate():
    # Use the P6 reader protocol, but always start our own child with the new reader.
    with subprocess.Popen([sys.executable,"-B","-u","-m",__spec__.name,"reader"],
                          text=True,stdin=subprocess.PIPE,stdout=subprocess.PIPE) as proc:
        def line():
            require(select.select([proc.stdout],[],[],80)[0],"Private API timeout")
            return proc.stdout.readline().strip()
        def rpc(cmd):
            print(cmd,file=proc.stdin,flush=True)
            return json.loads(line())
        try:
            require(line()=="ready","Reader startup")
            yield rpc
        finally:
            proc.stdin.close()
            proc.wait(timeout=15)
        require(proc.returncode==0,"Reader exit")


def disconnect():
    with candidate() as rpc:
        a.history(a.MYSQL,a.V2)
        a.history(a.MYSQL,a.V2)
        first = rpc("stats")
        require(first["fast_reads"]>=2 and first["connections"]==1,"Warm reader")
        with admin() as db, db.cursor() as c:
            c.execute("SELECT ID FROM information_schema.processlist WHERE user=%s AND db=%s",
                      (trial.ROLES["read"][0],trial.NAME))
            (conn,), = c.fetchall()
            c.execute("KILL CONNECTION %s",(int(conn),))
        code,_,body,_ = proxy.fetch(a.MYSQL,a.QUERY)
        failed = rpc("stats")
        require(code==503 and set(json.loads(body))=={"error"} and failed["entries"]==0
                and failed["generation"] is None and not failed["pilot"],"Stale data during outage")
        a.history(a.MYSQL,a.V2)
        after = rpc("stats")
        require(after["connections"]==2 and after["generation"]==5,"Reconnect failed")
        passed("disconnect",http=code,empty_cache=True,connections=2,ids=[trial.old,trial.new])


def healthy():
    with (LIVE/"watch.jsonl").open("rb") as f:
        f.seek(max(0,f.seek(0,2)-4096))
        probe = json.loads(f.read().split(b"\n")[-2])
    p = read(LIVE/"progress.json")
    positions = [r for m in p["monitors"].values() for r in m["positions"]]
    require(not (OUT/"stop").exists() and not (LIVE/"stop").exists() and not p["pending"] and
            "error" not in probe and 0<=time.time()-probe["t"]<30 and len(positions)==45 and
            all(r[-1]==0 for r in positions) and all(not m["stale"] and not m["alerts"]
            for m in p["monitors"].values()), "T06 health")
    require(float(Path("/proc/pressure/io").read_text().split("full avg10=")[1].split()[0])<5,
            "Storage pressure")
    require(int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])>2200000,
            "Memory reserve")


def observe():
    healthy()
    units = ["gomo-v2-"+x for x in ("p6f-live","p6f-monitor","p6f-watch","p2-api","p6-m17")]
    units.extend(read(LIVE/"start.json")["services"])
    text = subprocess.check_output(["systemctl","show",*units,"-p","Id,ActiveState,MainPID,NRestarts"],text=True)
    rows = [dict(s.split("=",1) for s in block.splitlines()) for block in text.strip().split("\n\n")]
    require(len(rows)==len(units) and all(x["ActiveState"]=="active" and int(x["MainPID"])>0
            and x["NRestarts"]=="0" for x in rows),"Service changed")
    for port in PORTS:
        require(not subprocess.check_output(["ss","-lntH","sport","=",":"+str(port)]),"Port occupied")
    return dict(services={x["Id"]:x["MainPID"] for x in rows},config=base.sha(serve.CONFIG.read_bytes()),
                p7={p.name:base.sha(p.read_bytes()) for p in P7.glob("*") if p.is_file()},
                reader=base.sha(Path(__file__).with_name("fast.py").read_bytes()),
                driver=base.sha(Path(__file__).read_bytes()))


def run():
    before = observe()
    require((P7/"interruptions.jsonl").exists() and not (OUT/"before.json").exists(),"Fresh trial only")
    save("before",before)
    done = threading.Event()
    def monitor():
        while not done.wait(4):
            try:
                healthy()
            except Exception as exc:
                print("Yield to live services",exc,flush=True)
                os._exit(3)  # systemd collects the private cgroup and releases its tmpfs
    worker = threading.Thread(target=monitor,daemon=True)
    worker.start()
    try:
        with mysql(), gateway_log(), patch.object(trial,"setup",setup), patch.object(a,"candidate",candidate):
            trial.init()
            a.drill()
            disconnect()
            a.restart()
    finally:
        done.set()
        worker.join()
        after = observe()
        save("after",after)
        require(before==after,"Isolation failure")
    check = route(RUN)
    ok = all(r["met"] for r in check["warm"].values())
    save("review",dict(status="PASS" if ok else "HOLD",reader="PublishedReader",authority="V1",
                       promote=False,replaces_p6_audit=False,services=len(after["services"]),details=check))
    print("HTTP trial",RUN,ok,flush=True)
    require(ok,"HTTP latency HOLD")


if __name__=="__main__":
    configure()
    if sys.argv[1:]==["reader"]:
        with patch.object(a,"Snapshot",PublishedReader):
            a.child()
    else:
        run()
