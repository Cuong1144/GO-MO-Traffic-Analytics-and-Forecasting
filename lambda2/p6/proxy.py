"""Loopback GET-only gateway. Each request retains the generation it acquired."""
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import threading
import json
from urllib.parse import urlsplit
from .common import require,append,STATE,digest,encoded

PORT = 28767
BACKENDS = {"v1":(8767,28768),"v2":(18767,28769)}


def fetch(port,path):
    conn = HTTPConnection("127.0.0.1",port,timeout=10)
    try:
        conn.request("GET",path)
        res = conn.getresponse()
        return res.status,res.getheader("Content-Type"),res.read(),res.getheader("X-Generation")
    finally:
        conn.close()


class Route:
    @classmethod
    def recover(cls,proofs):
        pointer = json.loads((STATE/"pointer.json").read_bytes())
        name,n = pointer["name"],pointer["generation"]
        require(name in BACKENDS and type(n) is int and n>0 and
                pointer["barrier"]==proofs[name],"Unverified generation")
        route = cls()
        route.current = name,n
        return route

    def __init__(self):
        self.lock = threading.Lock()
        self.current = ("v1",0)
        self.active = {}
        self.entered = threading.Event()
        self.resume = threading.Event()

    @contextmanager
    def pin(self):
        with self.lock:
            name,n = self.current
            self.active[n] = self.active.get(n,0)+1
        try:
            yield name,n
        finally:
            with self.lock:
                self.active[n]-=1

    def change(self,expected,target,left,right):
        with self.lock:
            require(target in BACKENDS and self.current==expected and target!=expected[0],"Stale generation")
            if left!=right or not left.get("snapshot") or not left.get("version"):
                append("routing",dict(refused=target,changed=[k for k in set(left)|set(right) if left.get(k)!=right.get(k)]))
                return False
            n = expected[1]+1
            record = dict(name=target,generation=n,barrier=left,draining=self.active.get(n-1,0))
            tmp = STATE/"pointer.tmp"
            tmp.write_bytes(encoded(record))
            tmp.replace(STATE/"pointer.json")
            self.current = target,n
            append("routing",record)
            return True


def handler(route):
    class Gateway(BaseHTTPRequestHandler):
        def log_message(self,*args):
            pass

        def do_GET(self):
            path = urlsplit(self.path)
            if path.scheme or path.netloc or path.path not in ("/","/api/status","/trial/api/status"):
                return self.send_error(404)
            trial = path.path.startswith("/trial/")
            with route.pin() as (name,generation):
                if self.headers.get("X-P6-Drain")=="1":
                    route.entered.set()
                    route.resume.wait(8)
                try:
                    code,mime,body,_ = fetch(BACKENDS[name][int(trial)],self.path[6:] if trial else self.path)
                except OSError:
                    return self.send_error(502)
                self.send_response(code)
                self.send_header("Content-Type",mime)
                self.send_header("Content-Length",str(len(body)))
                self.send_header("Cache-Control","no-store")
                self.send_header("X-Generation",str(generation))
                self.send_header("X-Source",name)
                self.end_headers()
                self.wfile.write(body)
                append("http",dict(source=name,generation=generation,status=code,trial=trial))
    return Gateway


@contextmanager
def serve(port,cls):
    class Server(ThreadingHTTPServer):
        daemon_threads = False
        request_queue_size = 64
    with Server(("127.0.0.1",port),cls) as server:
        thread = threading.Thread(target=server.serve_forever,args=(.05,))
        thread.start()
        try:
            yield
        finally:
            server.shutdown()
            thread.join()
