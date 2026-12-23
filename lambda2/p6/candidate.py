"""Disposable P6 reader. Only SQL rows from one published P2 generation are reusable."""
from collections import OrderedDict
from http.server import ThreadingHTTPServer
import json
import os
import pwd
import resource
import sys
import threading
from time import monotonic

from lambda2.p2 import serve
from lambda2.p2.common import STATE, guard, previous, require
from .pilot import Pilot

PORT = 28770


class Rows:
    """M11 consumes immutable Row tuples. Never memoize the time-dependent dashboard."""
    def __init__(self, limit=512, budget=8*1024**2):
        self.limit, self.budget = limit, budget
        self.entries = OrderedDict()
        self.size = self.hits = self.misses = self.evictions = 0
        self.gen = None
        self.pilot = None

    def bind(self, gen, reader):
        if gen != self.gen:
            self.pilot = None
            self.entries.clear()
            self.size = 0
        self.gen, self.reader = gen, reader

    def execute(self, sql, values=()):
        if self.pilot is not None:
            result = self.pilot.get(sql,values)
            if result is not None:
                return result
        key = sql, tuple(values)
        if key in self.entries:
            self.hits += 1
            self.entries.move_to_end(key)
            return serve.Result(self.entries[key][0])
        self.misses += 1
        result = self.reader.execute(sql, values)
        # Approximate Python heap footprint, with a separate hard limit on entry count.
        size = (sys.getsizeof(sql) + sum(map(sys.getsizeof, values)) + 256
                + sum(256 + sys.getsizeof(row) + sum(map(sys.getsizeof,row)) for row in result))
        if size <= self.budget:
            while self.entries and (len(self.entries)>=self.limit or self.size+size>self.budget):
                _, (_, cost) = self.entries.popitem(last=False)
                self.size -= cost
                self.evictions += 1
            self.entries[key] = tuple(result), size
            self.size += size
        return result


class Snapshot:
    def __init__(self):
        self.lock = threading.Lock()
        self.db = None
        self.rows = Rows()
        self.connections = self.reads = 0
        self.wait_s = 0.

    def close(self):
        db,self.db = self.db,None
        self.rows.bind(None,None)
        if db is not None and db.open:
            db.close()

    def __call__(self,cfg,reference,password,gen,*args):
        if set(cfg.values())!={"mysql"}:
            return serve.render(cfg,reference,password,gen,*args)
        start = monotonic()
        with self.lock:
            self.wait_s += monotonic()-start
            try:
                if self.db is None:
                    self.db = serve.connect("read",password)
                    self.connections += 1
                    with self.db.cursor() as cursor:
                        cursor.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                with self.db.cursor() as cursor:
                    cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
                    cursor.execute("SELECT gen FROM publication WHERE slot=1")
                    active = cursor.fetchone()
                    require(active and active[0] is not None,"No publication")
                self.rows.bind(active[0],serve.Reader(self.db))
                data = serve.render(cfg,reference,password,gen,*args,mysql_reader=self.rows)
                self.db.rollback()
                self.reads += 1
                return data
            except Exception:
                self.close()
                raise

    def stats(self):
        r = resource.getrusage(resource.RUSAGE_SELF)
        pilot = self.rows.pilot
        return dict(generation=self.rows.gen,requests=self.reads,connections=self.connections,
                    pilot=pilot.checks if pilot else None,pilot_hits=pilot.hits if pilot else 0,
                    packed_bytes=pilot.size if pilot else 0,
                    hits=self.rows.hits,misses=self.rows.misses,evictions=self.rows.evictions,
                    estimated_bytes=self.rows.size,entries=len(self.rows.entries),wait_s=self.wait_s,
                    peak_kib=r.ru_maxrss,cpu_s=r.ru_utime+r.ru_stime,
                    read_blocks=r.ru_inblock,write_blocks=r.ru_oublock)


def main():
    guard()
    source = previous("04-sync")
    ref = serve.SERVE/source["reference"]
    require(ref.resolve().parent==serve.SERVE and ref.is_file() and not ref.is_symlink(),"Bad reference")
    password = (STATE/"read.secret").read_text()
    user = pwd.getpwnam("gomo")
    os.setgroups([])
    os.setgid(user.pw_gid)
    os.setuid(user.pw_uid)
    reader = Snapshot()
    if sys.argv[1:]==["pilot"]:
        with serve.connect("read",password) as db:
            reader.rows.bind(source["generation"],None)
            reader.rows.pilot = Pilot.preload(db,source["generation"])
    api = serve.handler(ref,password,source["generation"],renderer=reader)
    with ThreadingHTTPServer(("127.0.0.1",PORT),api) as server:
        worker = threading.Thread(target=server.serve_forever,daemon=True)
        worker.start()
        try:
            print("ready",flush=True)
            for command in sys.stdin:
                if command.strip()!="stats":
                    break
                print(json.dumps(reader.stats()),flush=True)
        finally:
            server.shutdown()
            worker.join()
            reader.close()


if __name__=="__main__":
    main()
