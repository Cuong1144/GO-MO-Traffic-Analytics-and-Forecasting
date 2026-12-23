"""Keep a verified reader online while warming the next isolated SQL instance."""
import json, os, sqlite3, threading, time, subprocess, sys, re
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from http.client import HTTPConnection
from pathlib import Path
from contextlib import closing
from urllib.request import urlopen

ROOT=Path("/opt/gomo-p8")
STATE=Path("/var/lib/gomo-p8")
BASE=ROOT/"tests/runtime/lambda2_a18"
active=None
lock=threading.Lock()
users={28881:0,28882:0}


class Gateway(BaseHTTPRequestHandler):
    def do_GET(self):
        with lock:
            port=active
            if not port:
                self.send_error(503)
                return
            users[port]+=1
        try:
            with closing(HTTPConnection("127.0.0.1",port,timeout=20)) as c:
                c.request("GET",self.path,headers={k:v for k,v in self.headers.items()
                          if k.lower() in ("host","accept","authorization","cookie","origin")})
                response=c.getresponse()
                body=response.read()
                self.send_response(response.status)
                for k,v in response.getheaders():
                    if k.lower() not in ("connection","transfer-encoding","server","date","content-length"):
                        self.send_header(k,v)
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)
        except OSError:
            self.send_error(502)
        finally:
            with lock:
                users[port]-=1

    def log_message(self,*args):
        pass


def launch(port,run):
    if not re.fullmatch("e2e[1-9][0-9]{0,3}",run):
        raise ValueError(run)
    unit=f"gomo-p8-slot-{port}"
    subprocess.run(["systemctl","stop",unit],stderr=subprocess.DEVNULL)
    subprocess.run(["systemd-run","--quiet","--collect","--unit="+unit,
        "--working-directory="+str(ROOT),"--setenv=WSL_DISTRO_NAME=GO-MO-P0",
        "--setenv=P8_PORT="+str(port),"-p","TemporaryFileSystem=/tmp:size=1600M,mode=1777",
        "-p","InaccessiblePaths=-/run/mysqld","-p","MemoryMax=3200M","-p","CPUQuota=140%",
        "-p","Nice=12","-p","PartOf=gomo-p8-serve.service",
        "/bin/bash","lambda2/p8/e2e/run.sh",run,"serve"],check=True)


def verify(port,run):
    proof=BASE/run
    with urlopen(f"http://127.0.0.1:{port}/api/status?sensor=1001&forecast_sensor=1001",timeout=6) as f:
        data=json.load(f)
    return (data["observed"]["stream"]==json.loads((proof/"04-speed.json").read_bytes())["stream"]
            and data["observed"]["revision"]==180
            and data["forecast"]["release"]["id"]==json.loads((proof/"05-sinks.json").read_bytes())["fid"]
            and data["forecast"]["release"]["rows"]==53268
            and len(data["comparisons"])==3 and all(x["delta"]==0 and x["state"]=="match" for x in data["comparisons"]))


def switch(run):
    global active
    old=active
    port=28882 if old==28881 else 28881
    launch(port,run)
    for _ in range(90):
        time.sleep(2)
        try:
            if verify(port,run):
                break
        except Exception:
            continue
    else:
        subprocess.run(["systemctl","stop",f"gomo-p8-slot-{port}"])
        raise TimeoutError(run)
    with lock:
        active=port
    print("Published",run,port,flush=True)
    if old:
        while users[old]:
            time.sleep(.2)
        subprocess.run(["systemctl","stop",f"gomo-p8-slot-{old}"])


def main():
    if os.getenv("WSL_DISTRO_NAME")!="GO-MO-P0" or Path.cwd()!=ROOT:
        raise RuntimeError("Clone only")
    db=sqlite3.connect(STATE/"queue.db")
    server=ThreadingHTTPServer(("127.0.0.1",28880),Gateway)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    current=None
    while True:
        row=db.execute("SELECT run FROM queue WHERE state='done' ORDER BY rowid DESC LIMIT 1").fetchone()
        run=row[0] if row else "e2e2"
        try:
            if run!=current or (STATE/"reload").exists():
                (STATE/"reload").unlink(missing_ok=True)
                switch(run)
                current=run
            elif not verify(active,current):
                switch(run)
        except Exception as error:
            print("Reader error",error,flush=True)
            if current==run:
                current=None
        time.sleep(8)


if __name__=="__main__":
    main()
