"""P0 recovery drill. Run in a newly registered WSL clone, before starting workers."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from urllib.request import urlopen


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as source:
        while block := source.read(1024**2):
            h.update(block)
    return h.hexdigest()


def backup(path, target):
    if target.exists():
        raise FileExistsError(target)
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)) as src, \
            closing(sqlite3.connect(target)) as dest:
        src.backup(dest, pages=1024)
    with closing(sqlite3.connect(target.as_uri()+"?mode=ro", uri=True)) as db:
        if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
            raise ValueError(target)
        tables = {name for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        queries = dict(m14_queue="1", g05_out="1", journal="archived=0", m16_release="done=0",
                       m17_span="finished IS NULL", m17_fault="1", m17_late="1")
        pending = {k: db.execute(f"SELECT count(*) FROM {k} WHERE {v}").fetchone()[0]
                   for k, v in queries.items() if k in tables}
        return dict(bytes=target.stat().st_size, sha256=digest(target), pending=pending)


def offsets(rows):
    expected = {(f"G0{i}", p) for i in range(1, 8) for p in range(3)}
    if len(rows) != 21 or {(r["branch"], r["partition"]) for r in rows} != expected:
        raise ValueError("Expected 21 distinct positions")
    return [r for r in rows if r["committed"] is None or
            not r["begin"] <= r["committed"] == r.get("local_next", 0) <= r["end"] or r["alerts"]]


def run(*args):
    return subprocess.check_output(args, text=True, timeout=180)


def drill(root, out):
    if os.getenv("WSL_DISTRO_NAME") != "GO-MO-P0" or os.geteuid() != 0:
        raise RuntimeError("Only run in GO-MO-P0")
    os.umask(0o077)
    out.mkdir()
    tree = root / "v1"
    meta = json.loads((root / "cold.json").read_bytes())
    for name, sha in meta["files"].items():
        if digest(tree / name) != sha:
            raise ValueError(name)
    sys.path.insert(0, str(tree))
    from M00 import stack
    from M12 import admin
    from M17 import monitor
    services = stack.services()
    if any(services[u]["pid"] for u in stack.UNITS.values()):
        raise RuntimeError("Expected a quiescent restore")
    profile = stack.configure_g01()
    result = dict(disk_sha256=meta["sha256"], files=len(meta["files"]), services=services,
                  profile=profile, sensors=len(json.loads((tree/profile["sensor_ids"]).read_bytes())),
                  ports=run("ss", "-ltnH").splitlines(), free=shutil.disk_usage("/").free,
                  m13_pids=[p.parent.name for p in Path("/proc").glob("[0-9]*/cmdline")
                            if b"M13.producer" in p.read_bytes().split(b"\0")],
                  kafka_config=digest(Path("/etc/gomo/kafka/server.properties")),
                  db={})
    for path in monitor.DEFAULT_DBS:
        result["db"][path.name] = backup(path, out / path.name)
    ref = json.loads((root.parent/"e2e_20261215/final.json").read_bytes())
    with closing(sqlite3.connect((out/"dashboard.sqlite").as_uri()+"?mode=ro", uri=True)) as db:
        result["history"] = {fid: n for fid, n in db.execute(
            "SELECT id,count(*) FROM forecast_point GROUP BY id")}
        result["observed"] = db.execute("SELECT count(*) FROM observation WHERE stream=?",
                                        (ref["stream"],)).fetchone()[0]
        if result["history"].get(ref["forecast_id"]) != 53268 or result["observed"] != 799020:
            raise ValueError("Historical release incomplete")
    client = admin.connect()
    admin.check_topics(client, admin.TOPICS)
    result["kafka"] = monitor.snapshot(client, [out / p.name for p in monitor.DEFAULT_DBS])
    result["unsafe"] = offsets(result["kafka"]["partitions"])
    sql = out / "mysql.sql"
    with sql.open("xb") as f:
        subprocess.run(["mysqldump", "--single-transaction", "--quick", "--skip-lock-tables",
                        "--no-tablespaces", "--set-gtid-purged=OFF", "--databases",
                        "gomo_sensors", "gomo_metastore"], stdout=f, check=True, timeout=180)
    result["mysql"] = dict(sha256=digest(sql), bytes=sql.stat().st_size,
        tables=run("mysql", "-Nse", "SELECT table_schema,engine,count(*) FROM information_schema.tables "
                   "WHERE table_schema IN ('gomo_sensors','gomo_metastore') GROUP BY table_schema,engine"))
    manifest = out / "hdfs.txt"
    manifest.write_text(run("runuser", "-u", "gomo", "--", "bash", "-c",
                            "source M00/env.sh && hdfs dfs -ls -R /gomo"))
    result["hdfs"] = dict(sha256=digest(manifest), entries=len(manifest.read_text().splitlines()))
    with urlopen("http://127.0.0.1:11000/oozie/v2/jobs?user.name=gomo&jobtype=coord&len=1000",
                 timeout=15) as response:
        jobs = json.load(response)
    result["oozie_total"] = jobs.get("total",len(jobs["coordinatorjobs"]))
    result["schedules"] = [{k: j.get(k) for k in ("coordJobId", "coordJobName", "status", "startTime",
                            "endTime", "frequency", "timeUnit", "nextMaterializedTime")}
                           for j in jobs["coordinatorjobs"]]
    (out / "restore.json").write_text(json.dumps(result, indent=2))
    if result["unsafe"] or result["kafka"]["unavailable"]:
        raise ValueError("Review restore.json before launching workers")
    if result["kafka"]["faults"]:
        print("Saved faults pending shutdown verification by guard.py",file=sys.stderr)
    print("Verified", len(result["db"]), "SQLite backups, 21 positions and history", result["history"])


if __name__ == "__main__":
    drill(*map(Path, sys.argv[1:]))
