"""Opt-in clone M11 API. The existing control port and readers.json are never changed."""
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import os
import pwd
import json
import sys
from threading import RLock
from time import monotonic

from lambda2.p6.candidate import Snapshot
from lambda2.p6.pilot import Pilot
from . import serve
from .common import STATE,guard,previous,require

PORT = 28771


class CacheMiss(Exception):
    pass


class CachedOnly:
    @staticmethod
    def execute(sql,values):
        # Never fetch a missing row outside the snapshot used by the slow path.
        raise CacheMiss


class PublishedReader(Snapshot):
    """A hit requires a live publication check AND complete, same-generation SQL rows."""
    def __init__(self):
        super().__init__()
        self.lock = RLock()
        self.fast_reads = self.retries = 0

    def __call__(self,cfg,reference,password,gen,*args):
        if set(cfg.values())!={"mysql"}:
            return serve.render(cfg,reference,password,gen,*args)
        start = monotonic()
        with self.lock:
            self.wait_s += monotonic()-start
            if self.db is not None:
                try:
                    require(self.db.open and self.db.get_autocommit(),"Invalid session")
                    with self.db.cursor() as cursor:
                        cursor.execute("SELECT gen FROM publication WHERE slot=1")
                        active = cursor.fetchone()
                    require(active and active[0] is not None,"Missing publication")
                    self.rows.bind(active[0],CachedOnly())
                    # M11 recomputes age and upcoming horizons. The standard HTTP handler
                    # reads M13 and M17 for each request, even when all SQL rows hit.
                    data = serve.render(cfg,reference,password,gen,*args,mysql_reader=self.rows)
                    self.fast_reads += 1
                    self.reads += 1
                    return data
                except CacheMiss:
                    self.retries += 1
                except Exception:
                    self.close()
                    raise
            # A new consistent read starts here. Snapshot checks gen again before binding
            # any cached rows, including when the pointer changed during a cache miss.
            return super().__call__(cfg,reference,password,gen,*args)

    def stats(self):
        return dict(super().stats(),fast_reads=self.fast_reads,retries=self.retries)


@contextmanager
def endpoint():
    guard()
    source = previous("04-sync")
    ref = serve.SERVE/source["reference"]
    require(ref.resolve().parent==serve.SERVE and ref.is_file() and not ref.is_symlink(),"Bad reference")
    password = (STATE/"read.secret").read_text()
    user = pwd.getpwnam("gomo")
    os.setgroups([])
    os.setgid(user.pw_gid)
    os.setuid(user.pw_uid)
    reader = PublishedReader()
    try:
        with serve.connect("read",password) as db,db.cursor() as cursor:
            cursor.execute("SELECT gen FROM publication WHERE slot=1")
            if cursor.fetchone()==(source["generation"],):
                reader.rows.bind(source["generation"],None)
                reader.rows.pilot = Pilot.preload(db,source["generation"])
        yield serve.handler(ref,password,source["generation"],renderer=reader),reader
    finally:
        reader.close()


if __name__=="__main__":
    with endpoint() as (handler,reader):
        if sys.argv[1:]==["check"]:
            from lambda2.p6.proxy import serve as listen
            with listen(PORT,handler):
                print("ready",flush=True)
                for line in sys.stdin:
                    if line.strip()!="stats":
                        break
                    print(json.dumps(reader.stats()),flush=True)
        else:
            with ThreadingHTTPServer(("127.0.0.1",PORT),handler) as server:
                server.daemon_threads = False
                server.serve_forever()
